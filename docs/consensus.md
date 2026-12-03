# Consensus

Status: **partially implemented** (ROADMAP M3). Each `dsoc-node` runs a member of the cluster's Raft group using [Apache Ratis](https://ratis.apache.org) 3.3.1 ([ADR-0005](decisions/0005-consensus-apache-ratis.md)). The replicated state machine is a placeholder counter; the coordination state machine (leases, fencing, ownership) arrives in M4–M7. The project does not implement Raft itself.

Code lives in the `consensus` module, package `dsoc.consensus`.

## Components

| Component | Class | Role |
|-----------|-------|------|
| Group mapping | `ClusterGroup` | Node config → Ratis group ID, peer IDs and peer addresses. |
| Server properties | `RatisProperties` | Node config → Ratis properties; sets and checks the safety-relevant settings. |
| Options | `ConsensusOptions` | Election timeouts (not in the config file). |
| Server | `ConsensusServer` | Starts and stops this node's Ratis server; enforces explicit storage formatting. |
| Placeholder state machine | `CounterStateMachine` | `INCREMENT` / `GET`, used until M4. |
| Logging bridge | `logging.RatisLogging`, `logging.Slf4jProvider` | Routes Ratis's SLF4J output into the node's log sink. |

`dsoc-node` (`node` module, `NodeRuntime`) owns the server and its lifecycle: `STARTING → RUNNING → STOPPING → STOPPED`. The Raft role (follower, candidate, leader) is managed by Ratis; the node logs every leader change it observes.

## Identities and addresses

- **Group:** one Raft group per cluster. Group ID = `UUID.nameUUIDFromBytes(cluster_id)` (UTF-8). Nodes configured with different `cluster_id`s are in different groups and cannot vote or replicate for each other.
- **Peer ID:** the decimal `node_id`.
- **Peer address:** the node's `member` entry (what other nodes dial). The server binds `peer_listen`. Ratis's gRPC transport serves peer, client and admin traffic on that one port.

## Storage and `--format`

Ratis stores the Raft log and metadata (term, vote) under `<data_dir>/ratis/<group-uuid>/`.

Raft is only safe if every member remembers its term, vote and log across restarts. A member that comes back with empty storage (a wiped disk, a wrong mount, a typo in `data_dir`) could vote a second time in a term it already voted in, and help elect a leader that is missing committed entries. Ratis does not detect this. The node therefore makes formatting explicit:

| Storage exists? | `--format` given? | Result |
|-----------------|-------------------|--------|
| no | yes | Creates storage. Use once, on a node's first start in a brand-new cluster. |
| yes | no | Recovers storage (normal restart). |
| no | no | Refuses to start: `no Raft storage at …`. |
| yes | yes | Refuses to start: `refusing to format: Raft storage already exists …`. |

A node that has lost its storage must not be restarted with `--format` into an existing cluster. Replacing it is a membership change (ROADMAP M9).

Without snapshots (M4), a restarting node rebuilds its state machine by replaying its entire log.

## Safety-relevant settings

Set explicitly in `RatisProperties.forNode` and checked by `RatisProperties.requireSafe` before the server starts; see ADR-0005 for the reasoning.

| Key | Value |
|-----|-------|
| `raft.server.log.unsafe-flush.enabled` | `false` |
| `raft.server.log.async-flush.enabled` | `false` |
| `raft.server.read.option` | `LINEARIZABLE` |
| `raft.server.read.leader.lease.enabled` | `false` |

**Election timeouts** are 1–2 s (`ConsensusOptions.DEFAULTS`), longer than Ratis's 150–300 ms defaults, so GC pauses and throttled shared-core VMs do not cause needless elections. The cost is slower failover: a crashed leader is replaced after roughly 1–2 s plus an election round. They will be tuned against measured pause times in M10.

## Threading

Ratis runs its own thread pools (gRPC, log workers, the state-machine updater). The state machine's `applyTransaction` is called one entry at a time, in log order, on the updater thread; queries arrive on other Ratis threads. `CounterStateMachine` keeps its value in an `AtomicLong` for that reason. `NodeRuntime.close()` may run on the shutdown-hook thread and is synchronized.

## Logging

Ratis logs through SLF4J. The `consensus` module provides the SLF4J backend, which forwards to the node's log sink with the component `node<N>.ratis.<Class>`. At `log_level = info`, Ratis output starts at WARN (its INFO output is routine and voluminous); at `debug` and `trace` it is passed through. This is the one piece of global state in our code (SLF4J has no way to pass a sink explicitly).

Warnings during a node failure or shutdown are expected, for example `Follower failed … retry`, `CANCELLED: client cancelled` and `already CLOSED`.

## JDK 25 and `sun.misc.Unsafe`

Ratis's bundled copy of Netty calls `sun.misc.Unsafe` memory-access methods, which JDK 25 warns about. The `dsoc-node` launcher and the test JVMs pass `--sun-misc-unsafe-memory-access=allow`, which keeps them working without the warning. A future JDK will remove these methods; every JDK upgrade must be checked against Ratis (ADR-0005).

## Testing

- **Unit** (`consensus/src/test`): group and peer mapping, generated properties, rejection of each unsafe setting, the logging bridge.
- **In-process cluster** (`consensus/src/integrationTest`): three Ratis servers over loopback gRPC in one JVM: election, replication to every member, leader shutdown and re-election, follower catch-up after restart, whole-cluster restart, deterministic rejection of an unknown command, and the format guard.
- **Processes** (`node/src/integrationTest`): three `dsoc-node` JVMs: writes commit; SIGKILL of the leader triggers re-election and writes continue; the killed node restarts from its storage and catches up; SIGTERM shuts a node down cleanly (exit status 143); a node refuses to start on empty storage without `--format`.

Both integration suites passed 5 consecutive reruns on macOS (JDK 25). They do not yet inject network faults; that is the M5 harness.

## Limitations and known gaps

- **Placeholder state machine.** No coordination logic and no snapshots yet (M4).
- **Rejected commands are logged as errors.** `CounterStateMachine` rejects unknown commands by failing the apply future, which Ratis logs at ERROR on every replica. The M4 state machine should return rejections as ordinary results.
- **No client API.** `client_listen` is not bound yet (M6). Tests use Ratis's own client.
- **No authentication or encryption** on the peer port. Deployment relies on private networking and firewall rules (ADR-0006).
- **Membership and failure-suspicion information is not exposed** beyond log lines. It will be added when shard rebalancing needs it (M8).
- **Static membership.** The group is formed from the config file; adding or removing members needs M9.
- **IPv6 member addresses** are formatted as `[addr]:port` but have not been tested with Ratis.
- **Dependency size.** Ratis and its bundled gRPC/Netty/protobuf add about 20 MB to the node's classpath.
- **Not yet measured:** commit latency, throughput, failover time.
