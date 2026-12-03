# ADR-0005: Use Apache Ratis for consensus instead of a custom Raft

- **Status:** Accepted
- **Date:** 2026-12-02
- **Supersedes:** [ADR-0003](0003-raft-core-structure.md) (custom Raft core). **Amends:** [ADR-0002](0002-wire-format.md) (scope) and [ADR-0004](0004-implementation-language-java.md) (networking dependencies).

## Context

The original plan (AGENTS.md §4.2, ADR-0003, ROADMAP M4–M6 and M10) was to implement Raft from scratch: elections, log replication, a write-ahead log, snapshots and membership changes. That is the largest and riskiest piece of remaining work, and none of it is what the system offers its users. The product is the coordination layer: leases, fencing tokens, ownership queries and shard assignment.

On 2026-12-02 the project owner decided to use an existing Raft implementation and concentrate effort on the coordination layer.

## Problem

Which Raft implementation should the system use, and how does it fit into the existing Java codebase (networking layer, configuration, logging conventions, testing strategy)?

## Considered alternatives

1. **Custom Raft (ADR-0003).** Full control and a deterministic simulator, but a large amount of work before the coordination layer can start, plus the risk of subtle safety bugs.
2. **Apache Ratis.** A Java Raft library maintained by the Apache Software Foundation and used in production by Apache Ozone and Apache IoTDB. It provides pluggable transports (gRPC, Netty), a segmented log with fsync, snapshots, membership changes, linearizable reads (ReadIndex), and a state-machine interface.
3. **SOFAJRaft.** A capable Java Raft library, but with a smaller English-language community and less recent activity.
4. **MicroRaft.** Small and readable, but it leaves transport and persistence to the user, so most of the I/O work of option 1 remains.
5. **An external coordination service (etcd, ZooKeeper).** Defeats the purpose of building a coordination system.

## Decision

Option 2: **Apache Ratis**, version 3.3.1 (current as of 2026-12-02).

### Integration

- **One Raft group per cluster.**
  - Group ID: `UUID.nameUUIDFromBytes(cluster_id)`.
  - Peer ID: the decimal `node_id`.
  - Peer address: the `member` address from the config.
  - The Ratis server binds `peer_listen`.

  Nodes configured with different cluster IDs are in different groups, so Ratis rejects their requests.
- **Storage:** the Ratis log and metadata live under `<data_dir>/ratis/`. State-machine snapshots use Ratis's state-machine storage in the same directory.
- **Peer transport:** Ratis's gRPC transport. It is Ratis's default and the most used in production. Ratis also supports a custom `RpcFactory`, so a transport built on our NIO layer is possible later. It is not planned unless measurements show the gRPC transport is a bottleneck.
- **Client transport:** our own NIO networking layer and frame format (ADR-0002) on `client_listen`. A node receives a client request, submits it to Ratis, and replies when the entry is applied. A follower answers with a not-leader redirect.

### State machine rules

- **Deterministic `applyTransaction`.** The result depends only on the previous state and the log entry: no clock reads, no randomness, no I/O except snapshots. Time enters only as values the leader stamps into commands, so every replica makes the same lease decision.
- **Threading.** Ratis applies entries in log order on its own state-machine updater thread. Queries can arrive on other Ratis threads, so shared state-machine data needs explicit synchronization or snapshots that are safe to publish to other threads.

### Safety-relevant Ratis configuration

These settings are set explicitly and checked at startup:

| Key | Value | Why |
|-----|-------|-----|
| `raft.server.log.unsafe-flush.enabled` | `false` (default) | `true` lets a follower acknowledge entries before they are durable. |
| `raft.server.log.async-flush.enabled` | `false` (default) | Kept off until its effect on durability has been analysed. |
| `raft.server.read.option` | `LINEARIZABLE` | The default (`DEFAULT`) reads the leader's state machine directly. A deposed leader could then serve stale ownership, which `GetOwner` must not do. |
| `raft.server.read.leader.lease.enabled` | `false` (default) | Leader leases depend on bounded clock drift. Off until the clock assumptions (AGENTS.md §5.6) say otherwise. |
| Election timeouts | Sized for measured GC pauses | A GC pause longer than the election timeout causes needless elections. |

### Fencing tokens

ROADMAP D4 still holds: a fencing token is the Raft log index of the entry that granted ownership. Ratis also writes its own metadata and configuration entries to the log, so indexes are strictly increasing but not consecutive. Clients must not read anything into the gaps.

## Verification so far

On 2026-12-02 a throwaway program, outside the repository, ran Ratis 3.3.1 on JDK 25.0.2. Three in-process servers using gRPC on loopback elected a leader and committed 5 writes. It also showed:

- **JDK warning:** JDK 25 prints a `sun.misc.Unsafe` terminal-deprecation warning, raised by the copy of Netty bundled in `ratis-thirdparty-misc` 1.1.0.
- **Logging:** Ratis logs through SLF4J and needs an SLF4J provider at runtime.
- **Log indexes:** the 5 writes landed at indexes 1, 3, 5, 7 and 9, with Ratis metadata entries in between.

## Follow-up decisions (2026-12-03, ROADMAP M3)

- **`sun.misc.Unsafe` warning:** the node launcher and test JVMs pass `--sun-misc-unsafe-memory-access=allow`. This only silences the JDK 25 warning; the removal risk above still stands.
- **Explicit storage formatting:** a node creates Raft storage only when started with `--format`, and refuses to start on empty storage otherwise. Ratis would silently format, letting a node with a wiped disk rejoin and vote twice in a term.
- **Election timeouts:** 1–2 s instead of Ratis's 150–300 ms, to tolerate GC pauses and shared-core VMs; to be tuned with measurements (M10).
- **SLF4J backend:** our own, forwarding into the node's log sink (no logging framework added).

Details are in [docs/consensus.md](../consensus.md).

## Tradeoffs

- **The project no longer implements Raft.** AGENTS.md's goal of implementing consensus from first principles is withdrawn. The learning and engineering focus moves to integrating Ratis correctly, the coordination state machine, and verifying the whole system under failures. Project documents must say "uses Apache Ratis", never "implements Raft".
- **No deterministic simulation of consensus.** Ratis owns its threads, timers and I/O, so the seeded simulator planned in ADR-0003 is not possible. Mitigations:
  - Deterministic unit tests of our state machine, which is a pure function of the log.
  - In-process multi-server tests.
  - Failure injection against real processes, with operation histories checked for linearizability.
  - Ratis's own test suite.
- **A heavy dependency.** `ratis-thirdparty` bundles (shades) gRPC, Netty, protobuf and Guava. This goes against AGENTS.md's preference for few dependencies. It is accepted because consensus is the one place where a proven implementation is worth more than one written in-house.
- **Two network stacks in one process.** Peer traffic uses Ratis gRPC (with its own threads and allocation behaviour); client traffic uses our NIO event loop. Latency analysis has to account for both.
- **Less control over the replication hot path.** Batching, flushing and allocation inside Ratis are tuned through its configuration, not our code. Commit latency is measured, not engineered line by line.
- **Logging conventions.** Ratis uses static SLF4J loggers internally. AGENTS.md's no-static-logger rule applies to our code only. We supply an SLF4J provider that writes into our log sink, or a minimal stderr provider.
- **JDK compatibility risk.** The `sun.misc.Unsafe` memory-access methods are scheduled to stop working in a future JDK. Until `ratis-thirdparty` moves off them, a JVM flag (`--sun-misc-unsafe-memory-access=allow`) may be needed. Each JDK upgrade must be checked against Ratis.

## Consequences

- **[ADR-0003](0003-raft-core-structure.md) is superseded.** The roadmap's custom Raft milestones (simulated core, WAL, Raft over real processes, InstallSnapshot, membership changes) are replaced by Ratis integration, state-machine and snapshot work, and black-box failure testing.
- **[ADR-0002](0002-wire-format.md) now covers the client protocol** and any node-to-node messages we add outside Ratis. Raft messages use Ratis's own protobuf/gRPC format.
- **The M2 networking layer is kept.** It carries the client API instead of Raft traffic.
- **Membership changes** use Ratis's `setConfiguration`, which implements joint consensus. Our work is the operational flow and the state-machine snapshot that a new node installs.
- **Durability of the Raft log** comes from Ratis's segmented log. Our durability work covers state-machine snapshots and checking Ratis's flush settings (table above).

## References

- Apache Ratis: https://ratis.apache.org
- Ongaro & Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*, 2014. Still required reading to configure and reason about Ratis correctly.
