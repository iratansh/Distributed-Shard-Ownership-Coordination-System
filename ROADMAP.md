# Roadmap

Milestone breakdown derived from [AGENTS.md](AGENTS.md). Each bullet is intended to be roughly one PR-sized, independently testable increment.

Status legend: `[ ]` planned · `[~]` in progress · `[x]` done

---

## Cross-cutting decisions

| # | Decision | Rationale |
|---|----------|-----------|
| D0 | **Implementation language: Java 25 (LTS)**, built with Gradle. Replaced C++20 on 2026-12-01 ([ADR-0004](docs/decisions/0004-implementation-language-java.md)). | Developer fluency; memory safety; mature NIO, concurrency and tooling. Costs: GC pauses, no TSan equivalent, less layout control. Mitigations and measurements are planned in ADR-0004 and M11.. |
| D1 | **Builds run natively with `./gradlew`; Linux-only work runs in Docker.** CI builds natively on Ubuntu. The Docker image is used for running on Linux and for failure injection (`iptables`/`tc`). (ADR-0001 as amended by ADR-0004.) | Java is portable, so the host build is the fast path; failure injection still needs Linux. |
| D2 | **Wire format:** small custom frame header (magic, version, message type, length) + Protocol Buffers payload. | Satisfies both "custom binary protocol with versioning" and "Protocol Buffers" from AGENTS.md. |
| D3 | **Raft core is a pure, deterministic state machine.** Inputs: messages, ticks. Outputs: messages to send, entries to persist, entries to apply. No I/O or threads inside. | Enables deterministic simulation testing of partitions, drops, reordering and crashes long before real failure injection. |
| D4 | **Fencing token = Raft log index of the ownership grant.** | Strictly monotonic across leader changes and restarts by construction. |
| D5 | **Failure detection is advisory only.** Heartbeat-based suspicion never directly mutates safety-critical state; membership and ownership changes go through Raft. | AGENTS.md §4.3 / §5.1. |

Each decision gets an ADR in `docs/decisions/` before the code that depends on it.

---

> **Language switch (2026-12-01):** M0–M2 were first built in C++20 and then ported to Java one-to-one, with equivalent tests ([ADR-0004](docs/decisions/0004-implementation-language-java.md)). The items below describe the Java implementation. The C++ version is in git history up to commit `31d2fc0`.

## M0: Decisions and dev environment

- [x] Linux dev image (`deployment/docker/dev.Dockerfile`, Temurin JDK 25 + iproute2/iptables) and `scripts/dev` to run the build in it.
- [x] ADR-0001 dev platform (D1), ADR-0002 wire format (D2), ADR-0003 Raft core structure (D3).
- [x] ADR-0004 implementation language (D0).

**Exit criteria:** the project builds and an empty test suite runs. ✔

## M1: Foundation

- [x] Gradle multi-module build (`core`, `networking`, `node`, `tools`), Java 25 toolchain, `-Xlint:all -Werror`, shared conventions in `buildSrc`, wrapper committed.
- [x] JUnit Jupiter for unit tests; a separate `integrationTest` suite; tests run with `-ea`.
- [x] Configuration loading: node ID, peer list, listen addresses/ports, data directory. No hardcoded IPs.
- [x] Minimal logger with no global mutable state (logger passed explicitly). Fixed fields: timestamp, level, component; free-text message with `{}` placeholders.
- [x] CI (GitHub Actions): `./gradlew check --warning-mode fail` on Ubuntu with JDK 25.

**Exit criteria:** CI green. (Not yet observed for the Java build; it runs on the next push.)

## M2: Networking

- [x] Resource ownership via `AutoCloseable` for channels, listeners, connectors and loops.
- [x] Nonblocking TCP listener/connector and a single-threaded NIO `Selector` event loop (epoll on Linux) with timers and a cross-thread task queue; runtime loop-thread confinement checks.
- [x] Message framing: frame encoder/decoder handling partial reads and writes; decoder property and random-input tests.
- [x] Connection lifecycle: connect, reconnect with backoff, idle/read timeouts, bounded outbound buffers (backpressure).
- [x] Echo client/server demo (`dsoc-echo`).
- [x] Hostname resolution off the loop thread (`Resolver`). Not in the original plan; needed so DNS never blocks the event loop.

**Exit criteria:** echo integration tests pass reliably (10 consecutive runs), including forced partial writes and reconnects. ✔ (In C++ this was "under TSan"; Java has no TSan, see ADR-0004 for the substitutes.)

## M3: Cluster connectivity (intentionally thin)

- [ ] Node identity and handshake (protocol version, node ID, cluster ID validation).
- [ ] Persistent peer-to-peer connections between all configured nodes.
- [ ] Heartbeat exchange.
- [ ] Failure suspicion states `ALIVE → SUSPECT → DEAD` exposed for observation only (D5).
- [ ] protobuf-java for message bodies (Gradle protobuf plugin), first used by the handshake.
- [ ] Static analysis in the build (Error Prone or SpotBugs), as a partial substitute for TSan-style checking.

**Exit criteria:** three local processes form a mesh; killing one is detected by the others; restarting it reconnects.

## M4: Raft core (simulated)

- [ ] Terms, `RequestVote`, randomized election timeouts, single vote per term.
- [ ] `AppendEntries`, log consistency check, conflict truncation (never truncating committed entries).
- [ ] Commit index advancement restricted to current-term entries (Raft paper §5.4.2).
- [ ] State machine application interface.
- [ ] Deterministic simulator: seeded RNG, virtual time, message drop / delay / duplicate / reorder, partitions, node crash/restart.
- [ ] Invariant checker: election safety, log matching, leader completeness, state machine safety.

**Exit criteria:** thousands of randomized seeds pass all invariants; failing seeds are reproducible.

## M5: Durable storage

- [ ] Append-only WAL with per-record CRC and length framing; detection/truncation of a torn tail.
- [ ] `FileChannel.force(true)` before responding wherever Raft requires durability.
- [ ] `currentTerm` / `votedFor` persisted atomically (write temp → `force` → atomic rename → `force` the directory).
- [ ] Note: on macOS, `force` maps to `fsync`, which does not flush the drive's write cache (`F_FULLFSYNC`). Durability claims apply to Linux only.
- [ ] Recovery on startup.
- [ ] Crash tests: kill the process at random points during writes and verify recovered state.

**Exit criteria:** recovered state is always a valid prefix of acknowledged state; no double votes after restart.

## M6: Raft over real processes

- [ ] Wire the Raft core (M4) to networking (M2/M3) and storage (M5).
- [ ] Node lifecycle: `STARTING → FOLLOWER ⇄ CANDIDATE → LEADER → STOPPING`.
- [ ] Multi-process integration-test harness (Docker network).
- [ ] Failure injector v1: kill/restart nodes, partitions and packet delay/loss via `iptables` / `tc netem` (in Docker).
- [ ] Process-pause injection (`SIGSTOP`/`SIGCONT`) to stand in for long GC pauses.

**Exit criteria:** leader kill triggers re-election; restarted follower catches up; no committed entry is lost.

## M7: Client API and idempotency

- [ ] Client protocol with leader redirect / not-leader responses.
- [ ] Client sessions: `(client_id, sequence_number)` dedup table in the replicated state machine.
- [ ] Linearizable reads via ReadIndex (or a no-op commit on leadership start).
- [ ] Document the consistency guarantee of every public operation.

**Exit criteria:** duplicate and retried requests across a leader change are applied exactly once (tested).

## M8: Leases and fencing

- [ ] Replicated ownership state machine: `AcquireLease`, `RenewLease`, `ReleaseLease`, `GetOwner`.
- [ ] Fencing tokens (D4) returned by the client API.
- [ ] Lease expiry decided on the leader using a monotonic clock and committed as a log entry; clients are told a shorter duration (server duration minus safety margin).
- [ ] New-leader behaviour: wait out the maximum outstanding lease before re-granting.
- [ ] `WatchOwnership`.
- [ ] Sample downstream resource that rejects stale fencing tokens.
- [ ] Document clock, drift, and process-pause assumptions.

**Exit criteria:** partition and pause tests never produce two owners with valid tokens accepted by the downstream resource.

## M9: Sharding

- [ ] Rendezvous hashing placement (ADR comparing it with consistent hashing).
- [ ] Configurable shard count.
- [ ] Shard ownership transitions committed through Raft: `OWNED → HANDING_OFF → RELEASED → OWNED(new)`.
- [ ] Controlled, rate-limited rebalancing driven by committed membership, not raw suspicion.

**Exit criteria:** shard movement after a node failure is close to the theoretical minimum; unowned time is bounded and measured.

## M10: Long-term operation

- [ ] Snapshots and log compaction.
- [ ] `InstallSnapshot` RPC.
- [ ] Raft membership changes (single-server add/remove).

**Exit criteria:** a fourth node joins under load and catches up via snapshot.

## M11: Observability and performance

- [ ] Prometheus metrics endpoint.
- [ ] Load generator (in the `tools` module).
- [ ] `benchmarks` module with JMH; profiling with JDK Flight Recorder and async-profiler.
- [ ] GC behaviour: pause logging, allocation-rate profiling, ZGC vs G1 comparison under load.
- [ ] Evaluate NIO overheads found by profiling (direct vs heap buffers, buffer pooling, selected-key churn).
- [ ] Latency histograms: p50 / p95 / p99 / p99.9; consensus vs. local latency tracked separately.
- [ ] Baseline benchmarks, then profiling, then targeted optimizations (each with before/after numbers).
- [ ] `docs/performance.md` with reproducible methodology.

**Exit criteria:** reproducible benchmark results committed; bottlenecks documented.

## M12: AWS deployment

- [ ] Cost estimate and AWS Budget alerts **before** provisioning.
- [ ] Three EC2 instances on private networking, security groups locked down.
- [ ] Deployment via Docker images (JRE base, e.g. `eclipse-temurin:25-jre`); config without hardcoded IPs.
- [ ] JVM sizing for small instances: heap limits, GC choice, container-aware memory settings.
- [ ] Failure drills on the real cluster (leader kill, follower restart, partition).
- [ ] Prometheus/Grafana, log access, and an operations runbook.

**Exit criteria:** the Definition of Done in AGENTS.md §12 deployment section is satisfied.

---

## Changes relative to AGENTS.md §11

- **Storage split out** of the Raft milestone (M5) so durability bugs are tested in isolation.
- **Failure injection starts early:** simulated in M4, real processes in M6.
- **Client sessions / idempotency (M7)** precede leases, which depend on them.
- **Snapshots and Raft membership changes (M10)** added; required for long-running operation and adding nodes.
- **Implementation language** changed from C++ to Java after M2 (ADR-0004). AGENTS.md was updated to match.
