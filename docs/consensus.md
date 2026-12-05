# Consensus and the replicated state machine

Status: **partially implemented** (ROADMAP M3–M9). Each `dsoc-node` runs a member of the cluster's Raft group using [Apache Ratis](https://ratis.apache.org) 3.3.1 ([ADR-0005](decisions/0005-consensus-apache-ratis.md)). The project does not implement Raft itself.

The replicated state machine holds linearizable **registers**, client **sessions** (ADR-0009), ownership **leases** with fencing tokens (ADR-0010) and **shard maps** (ADR-0011), with durable, checksummed snapshots ([ADR-0007](decisions/0007-replicated-state-machine.md)).

Code lives in the `consensus` module (package `dsoc.consensus`). Message schemas live in the `protocol` module.

## Components

| Component | Class | Role |
|-----------|-------|------|
| Group mapping | `ClusterGroup` | Node config → Ratis group ID, peer IDs and peer addresses. |
| Server properties | `RatisProperties` | Node config → Ratis properties; sets and checks the safety-relevant settings; snapshot triggering and retention. |
| Options | `ConsensusOptions` | Election timeouts, snapshot threshold, and test-only property overrides. |
| Server | `ConsensusServer` | Starts and stops this node's Ratis server; enforces explicit storage formatting; detects a member that stops on its own. |
| State | `state.CoordinationState` | The replicated state: a pure, deterministic function of the committed commands. |
| State machine | `CoordinationStateMachine` | Ratis adapter: applies entries, answers queries, takes, loads and installs snapshots. |
| Snapshot files | `snapshot.SnapshotFile` | Snapshot file format and its crash-safe write protocol. |
| Messages | `CoordinationMessages` | Builds command and query messages and decodes replies, for tests that use Ratis's own client. Applications use the client API ([client-api.md](client-api.md)). |
| Schemas | `protocol`: `dsoc/statemachine/v1/state_machine.proto` | Commands, results, queries and the snapshot payload. |
| Logging bridge | `logging.RatisLogging`, `logging.Slf4jProvider` | Routes Ratis's SLF4J output into the node's log sink. |

`dsoc-node` (`node` module, `NodeRuntime`) owns the server and its lifecycle: `STARTING → RUNNING → STOPPING → STOPPED`. The Raft role (follower, candidate, leader) is managed by Ratis; the node logs every leader change it observes.

## Member failure

Ratis closes this node's group member, but not the server or the JVM, when it hits an error it cannot recover from, for example an exception thrown while applying an entry. Such a process looks alive to a supervisor but no longer takes part in the cluster. Ratis does not notify the state machine in this case.

`ConsensusServer` runs a watchdog thread that checks the member's lifecycle every 500 ms. If the member is closing, closed or failed without `close()` having been called, `stoppedUnexpectedly()` completes. `dsoc-node` then logs the reason, shuts down, and exits with status **70**, so that a supervisor (systemd, Docker's restart policy) restarts it and Ratis recovers the member from storage. A requested shutdown (SIGTERM) still exits with 143.

A failed **snapshot** does not stop the member: Ratis logs `Failed to take snapshot` and tries again after every applied entry. The member keeps working, but its log cannot be purged until a snapshot succeeds, so disk usage grows. Nothing alerts on this yet (metrics, M10).

## Identities and addresses

- **Group:** one Raft group per cluster. Group ID = `UUID.nameUUIDFromBytes(cluster_id)` (UTF-8). Nodes configured with different `cluster_id`s are in different groups and cannot vote or replicate for each other.
- **Peer ID:** the decimal `node_id`.
- **Peer address:** the node's `member` entry (what other nodes dial). The server binds `peer_listen`. Ratis's gRPC transport serves peer, client and admin traffic on that one port.

## Commands and queries

| Operation | Kind | Result |
|-----------|------|--------|
| `RegisterWrite(key, value)` | command (replicated) | `RegisterWritten{revision}` |
| `RegisterCompareAndSet(key, expected_revision, value)` | command | `RegisterWritten{revision}`, or `Rejection{REVISION_MISMATCH, current_revision}`. `expected_revision = 0` means "must not exist". |
| `RegisterRead(key)` | query | `RegisterValue{found, value, revision}` |
| `StateDigest` | query | SHA-256 of the canonical state, register and session counts, last command index |
| `OpenSession(timeout_ms)` | command | `SessionOpened{session_id}`; the ID is the command's log index (M6) |
| `AcquireLease`, `RenewLease`, `ReleaseLease`, `ExpireLease` | command | `Lease{token, renewed_at, …}`, `LeaseEnded{ended}`, or `LEASE_HELD` / `LEASE_NOT_HELD` (M7) |
| `GetOwner(resource)` | query | `Owner{held, lease}` |
| `KeepAlive`, `CloseSession` | command, in a session | `SessionAck` |

Any register command may carry a session reference `(session_id, sequence)`, and every command may carry the submitting node's wall-clock time (`submit_time_ms`); see Sessions below.

- **Revisions.** A register's revision is the Raft log index of its last write, so revisions strictly increase across registers, leaders and restarts. Ratis writes its own entries too, so revisions are not consecutive.
- **Consistency.** Commands are linearizable: each is applied once it is committed, at its log position. Queries sent through Ratis's read-only path are linearizable too, because Ratis performs a ReadIndex round with `raft.server.read.option = LINEARIZABLE`. Stale reads from a chosen replica (`sendStaleRead`) are not linearizable and are used only by tests and diagnostics.
- **Known limitation: ReadIndex short-cut (found in M10, not yet fixed).** In Ratis 3.3.1 a leader confirms its leadership for a read by a heartbeat round, *unless* its commit index is no higher than one a majority has already acknowledged; then it answers at once (`ReadIndexHeartbeats.addAppendEntriesListener`). A leader that has been deposed but has not yet noticed (it steps down after hearing from no majority for the maximum election timeout, longer if it is paused) keeps a frozen commit index, so it can answer reads with values a new leader has since overwritten. Reads are therefore linearizable only under a timing assumption, as with a leader lease, not unconditionally. Writes, leases and fencing tokens are unaffected: they go through the log. The fix is open; see [performance.md](performance.md#reads).
- **Rejections are results.** Malformed commands, invalid arguments (empty key, key over 256 bytes, value over 64 KiB) and failed compare-and-set preconditions return a `Rejection`, identically on every replica. They still consume their log index.
- **Duplicates.** Commands in a client session are applied at most once per `(session_id, sequence)`, across leader changes, snapshots and restarts (next section). Commands without a session (used only by tests through Ratis's client) are deduplicated only by Ratis's in-memory retry cache.

## Sessions

Client sessions give exactly-once commands ([ADR-0009](decisions/0009-client-protocol-and-sessions.md), [client-api.md](client-api.md)). The state records, per session, the last sequence applied and its encoded result:

- a higher sequence is applied and its result recorded (gaps are allowed);
- the last sequence again returns the recorded result without applying anything;
- a lower sequence is rejected (`STALE_SEQUENCE`), and an unknown or expired session is rejected (`UNKNOWN_SESSION`), both without applying anything.

**Time without clocks.** The node that submits a command stamps it with its wall-clock time. The state keeps a monotonic *cluster time* (the largest stamp seen) and expires sessions idle for longer than their timeout. Replicas never read clocks, so they all expire the same sessions at the same log position. Clock skew between nodes changes when sessions expire, never whether a command is applied twice.

Sessions, their recorded results and the cluster time are in the snapshot. At most 100,000 sessions are open at once.

## Determinism

`CoordinationState` has no clocks, randomness, I/O, threads or Ratis types. Given the same `(index, command)` sequence, every instance returns the same results and reaches byte-identical state.

Snapshots list registers, sessions and leases in sorted order, so equal states encode identically. Time enters only as values inside commands: the submitting node's wall-clock stamp (used for session expiry), and the leader's decision to expire a lease (an `ExpireLease` command), never a replica's own clock.

## Leases

Lease commands (`AcquireLease`, `RenewLease`, `ReleaseLease`, `ExpireLease`, and the `GetOwner` query) are described in [lease-design.md](lease-design.md). The state never expires a lease by itself. `LeaseKeeper`, inside `CoordinationStateMachine`, runs only on the leader: it times every lease with `System.nanoTime()` from when the leader applied its grant or last renewal, and commits `ExpireLease(token, renewed_at)` when the time is up; a stale expiry has no effect. On `notifyLeaderReady` it restarts every timer at full duration, because a new leader cannot know when its predecessor last saw a renewal. Expiry commands are submitted through the member's own Raft server.

## Shard maps

Shard map commands (`CreateShardMap`, `JoinShardMap`, `RenewMembership`, `LeaveShardMap`, `AcknowledgeHandoff`, the leader-only `ExpireMember` and `ExpireHandoff`, and the `GetShardMap` query) are described in [sharding.md](sharding.md). Rebalancing is deterministic and runs inside `CoordinationState` (`ShardMaps`) on every replica, using rendezvous hashing from the `sharding` module. `LeaseKeeper` also times memberships and handoffs: after each command that touches a shard map, the state machine reports the map's memberships and pending handoffs, and the keeper reconciles its timers.

## Membership changes

Members are added and removed with Ratis's joint consensus, through `MembershipAdmin` and `dsoc-admin`, as compare-and-set changes against the leader's current configuration ([operations.md](operations.md), [ADR-0012](decisions/0012-membership-and-log-retention.md)). Ratis stores the configuration in its storage metadata, so it survives log purging and restarts; a node's `member` lines are only used to format its storage. A node that finds it has been removed exits with status 78 (`ConsensusServer.isMember()`).

## Log retention

The log is purged up to the latest snapshot, keeping `snapshot_threshold` entries behind it, in segments of `log_segment_kib` (default 8 MiB), even while a follower lags or is down: that follower then installs a snapshot. See [operations.md](operations.md#log-retention).

## Membership and failure suspicion

`ConsensusServer.status()` (and the client API's `GetClusterStatus`) reports this member's role, term, leader and applied index, and how long ago it last heard from each peer: every follower on the leader, the leader on a follower. These numbers are suspicion, not failure (ROADMAP D5); nothing in the replicated state depends on them.

## Snapshots

Ratis takes a snapshot every `snapshot_threshold` applied entries (default 10,000; see [configuration](configuration.md)) and when a server stops. The newest 2 are kept. Files live in `<data_dir>/ratis/<group-uuid>/sm/`:

| File | Meaning |
|------|---------|
| `snapshot.<term>_<index>` | Snapshot data: magic, version, term, index, protobuf payload, CRC32C. |
| `snapshot.<term>_<index>.md5` | Completion marker (Ratis's convention); its presence means the snapshot is complete. |
| `*.tmp` | Leftovers of an interrupted write; deleted at startup. |

**Write protocol:**
1. Write the data to a `.tmp` file and `fsync` it.
2. Rename it into place and `fsync` the directory.
3. Write the `.md5` file the same way: temporary file, `fsync`, rename, `fsync` the directory.

Only then is the snapshot reported to Ratis, which may then purge log entries the snapshot covers. A crash at any step leaves the previous snapshot as the newest complete one. Ratis's own MD5 helper does not `fsync`, so it is not used for writing.

**Startup:** the newest complete snapshot is loaded (and verified: checksum, header, and term/index against the file name), and Ratis replays the log entries after it. A corrupt snapshot stops the node rather than silently starting from older state.

**Lagging followers:** if the leader has purged entries a follower needs, it sends its newest snapshot. Ratis pauses the state machine, replaces its snapshot directory, and calls `reinitialize()`, which loads the snapshot. The state machine must track Ratis's lifecycle (`RUNNING → PAUSED → RUNNING`) for this; otherwise Ratis's apply thread fails a precondition and the member shuts down.

By default the leader keeps log entries that lagging followers still need (`raft.server.log.purge.upto.snapshot.index = false`), so installs happen only after long outages or when purging is forced (tests do this).

## Storage and `--format`

Ratis stores the Raft log and metadata (term, vote) under `<data_dir>/ratis/<group-uuid>/`, and snapshots in its `sm/` subdirectory.

Raft is only safe if every member remembers its term, vote and log across restarts. A member that comes back with empty storage (a wiped disk, a wrong mount, a typo in `data_dir`) could vote a second time in a term it already voted in, and help elect a leader that is missing committed entries. Ratis does not detect this. The node therefore makes formatting explicit:

| Storage exists? | `--format` given? | Result |
|-----------------|-------------------|--------|
| no | yes | Creates storage. Use once, on a node's first start in a brand-new cluster. |
| yes | no | Recovers storage (normal restart). |
| no | no | Refuses to start: `no Raft storage at …`. |
| yes | yes | Refuses to start: `refusing to format: Raft storage already exists …`. |

A node that has lost its storage must not be restarted with `--format` into an existing cluster. Replacing it is a membership change (ROADMAP M9).

## Safety-relevant settings

Set explicitly in `RatisProperties.forNode` and checked by `RatisProperties.requireSafe` before the server starts, after any overrides; see ADR-0005 for the reasoning.

| Key | Value |
|-----|-------|
| `raft.server.log.unsafe-flush.enabled` | `false` |
| `raft.server.log.async-flush.enabled` | `false` |
| `raft.server.read.option` | `LINEARIZABLE` |
| `raft.server.read.leader.lease.enabled` | `false` |
| `raft.server.read.leader.heartbeat-check.enabled` | `true` (Ratis's default; pinned in M10 because node overrides could otherwise turn it off) |

**Election timeouts** are 1–2 s (`ConsensusOptions.DEFAULTS`), longer than Ratis's 150–300 ms defaults, so GC pauses and throttled shared-core VMs do not cause needless elections. The cost is slower failover: a crashed leader is replaced after roughly 1–2 s plus an election round. M10 measured stop-the-world pauses of at most 14 ms with G1 and under 1 ms with ZGC on one machine ([performance.md](performance.md#garbage-collection-g1-and-zgc)), well inside 1 s, so the timeouts stay until they are measured on GCE.

## Threading

Ratis runs its own thread pools (gRPC, log workers, the state-machine updater). It calls `applyTransaction`, `takeSnapshot` and the lifecycle methods on the updater thread, one at a time; queries arrive on other Ratis threads.

`CoordinationStateMachine` guards the state with a read/write lock:
- Applies and snapshot loads take the write lock.
- Queries and snapshot captures take the read lock.
- The applied index is updated under the same lock as the state.

`NodeRuntime.close()` may run on the shutdown-hook thread and is synchronized. The member watchdog runs on its own daemon thread and only reads the member's lifecycle state.

## Logging

Ratis logs through SLF4J. The `consensus` module provides the SLF4J backend, which forwards to the node's log sink with the component `node<N>.ratis.<Class>`. At `log_level = info`, Ratis output starts at WARN (its INFO output is routine and voluminous); at `debug` and `trace` it is passed through. This is the one piece of global state in our code (SLF4J has no way to pass a sink explicitly).

Warnings during a node failure or shutdown are expected, for example `Follower failed … retry`, `CANCELLED: client cancelled` and `already CLOSED`.

## JDK 25 and `sun.misc.Unsafe`

Ratis's bundled copy of Netty calls `sun.misc.Unsafe` memory-access methods, which JDK 25 warns about. The `dsoc-node` launcher and the test JVMs pass `--sun-misc-unsafe-memory-access=allow`, which keeps them working without the warning. A future JDK will remove these methods; every JDK upgrade must be checked against Ratis (ADR-0005).

## Testing

**Unit tests** (`consensus/src/test`):
- `CoordinationState` semantics and validation.
- 300 seeded random command logs, each checked for:
  - results matching an independent reference model;
  - identical results and snapshot bytes across replays;
  - snapshot (round-tripped through bytes) plus the remaining log equalling the full replay.
- Snapshot files: round trip, Ratis-compatible MD5, detection of flipped bytes, truncation and misnamed files.
- A simulated crash after every step of the write protocol, checked against Ratis's own snapshot selection.
- Ratis properties and the logging bridge.

**In-process cluster** (`consensus/src/integrationTest`, three Ratis servers over loopback gRPC in one JVM):
- election and identical replicated state;
- compare-and-set through the log;
- leader shutdown and re-election;
- follower catch-up after restart;
- whole-cluster restart;
- a member that fails while applying an entry is reported, and a requested close is not;
- snapshot plus log replay after a full restart;
- snapshot installation on a lagging follower after the leader purged its log;
- rejections as results;
- the format guard.

**Processes** (`node/src/integrationTest`, `dsoc-node` JVMs):
- SIGKILL of the leader, then re-election and catch-up.
- A 15-second random-crash test: random nodes, leaders included, are SIGKILLed and restarted during continuous writes, with a snapshot every 8 entries. Afterwards every replica's digest must be identical and every acknowledged write readable. Across 5 runs, kills landed mid-snapshot in 3 runs and roughly 10 restarts per run loaded a snapshot.
- SIGTERM shutdown.
- The format guard.

All suites passed 5 consecutive runs on macOS (JDK 25), and on Linux (Ubuntu 24.04 container, Temurin 25; see ROADMAP M5 for the runs). SIGKILL leaves the kernel's page cache intact, so none of these tests exercise `fsync` itself; power-loss testing is not done yet.

**Network faults, pauses and linearizability** are tested by the chaos tests in the `chaos` module: see [failure-testing.md](failure-testing.md).

## Limitations and known gaps

- **Exactly-once needs a session.** Commands sent without a session (only tests do this, through Ratis's client) rely on Ratis's retry cache, which a restart loses.
- **A follower that stopped catching up** was seen once in the M6 chaos runs: after two isolations, the leader's record of the follower's log ran ahead of the follower's actual log, and the leader kept sending heartbeats the follower rejected (`INCONSISTENCY`), indefinitely. The cluster stayed available on the other two nodes and every history was linearizable, but one more failure would have stopped progress. It looks like a Ratis log-appender bug in the same family as [RATIS-2523](https://issues.apache.org/jira/browse/RATIS-2523) (open, no fixed release). Not reproduced on purpose yet; see [failure-testing.md](failure-testing.md).
- **Leases outlive their duration after a leader change** by up to one more duration (the new leader waits them out).
- **Rolling upgrades are unsupported.** A command kind unknown to an older replica is rejected there and accepted on newer ones, so mixed versions would diverge. New kinds need a committed cluster-version gate first (ADR-0007).
- **Recovery from a dead member needs a supervisor.** The node exits with status 70 when its member stops on its own (see [Member failure](#member-failure)), but nothing restarts it until deployment adds a supervisor (M11).
- **A failing snapshot is only logged.** The member keeps running but its log is not purged; no alert yet.
- **Snapshot cost.** A snapshot serializes the whole state in memory and pauses applies while the state is captured. Fine for current sizes; not measured.
- **Durability of installed snapshots** depends on Ratis's follower-side file handling, which does not `fsync` the way our writer does. Not verified.
- **macOS durability.** `fsync` does not flush the drive's write cache on macOS; durability claims apply to Linux.
- **No authentication or encryption** on the peer port. Deployment relies on private networking and firewall rules (ADR-0006).
- **IPv6 member addresses** are formatted as `[addr]:port` but have not been tested with Ratis.
- **Dependency size.** Ratis and its bundled gRPC/Netty/protobuf add about 20 MB to the node's classpath; protobuf-java adds about 2 MB.
- **Not yet measured:** commit latency, throughput, failover time, snapshot time.
