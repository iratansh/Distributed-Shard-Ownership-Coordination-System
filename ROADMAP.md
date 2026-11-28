# Roadmap

Milestone breakdown derived from [AGENTS.md](AGENTS.md). Each bullet is intended to be roughly one PR-sized, independently testable increment.

Status legend: `[ ]` planned · `[~]` in progress · `[x]` done

---

## Cross-cutting decisions

| # | Decision | Rationale |
|---|----------|-----------|
| D1 | **All builds and tests run in Docker (Linux).** The host is macOS; `epoll`, `iptables`/`tc` and the sanitizer toolchain we target are Linux-only. No kqueue backend. | One environment for dev, CI and deployment. Avoids maintaining a second I/O backend. |
| D2 | **Wire format:** small custom frame header (magic, version, message type, length) + Protocol Buffers payload. | Satisfies both "custom binary protocol with versioning" and "Protocol Buffers" from AGENTS.md. |
| D3 | **Raft core is a pure, deterministic state machine.** Inputs: messages, ticks. Outputs: messages to send, entries to persist, entries to apply. No I/O or threads inside. | Enables deterministic simulation testing of partitions, drops, reordering and crashes long before real failure injection. |
| D4 | **Fencing token = Raft log index of the ownership grant.** | Strictly monotonic across leader changes and restarts by construction. |
| D5 | **Failure detection is advisory only.** Heartbeat-based suspicion never directly mutates safety-critical state; membership and ownership changes go through Raft. | AGENTS.md §4.3 / §5.1. |

Each decision gets an ADR in `docs/decisions/` before the code that depends on it.

---

## M0: Decisions and dev environment

- [x] `Dockerfile` for the dev/build image (compiler, CMake, Ninja, protobuf, GoogleTest, Google Benchmark, iproute2/iptables).
- [x] Helper script(s) in `scripts/` to build and run tests inside the container.
- [x] ADR-001 dev platform (D1), ADR-002 wire format (D2), ADR-003 Raft core structure (D3).

**Exit criteria:** an empty project builds and an empty test suite runs inside the container.

## M1: Foundation

- [x] CMake project, C++20, `-Wall -Wextra -Werror`, presets for Debug / Release / ASan+UBSan / TSan.
- [x] GoogleTest integration and a first trivial unit test.
- [x] Configuration loading: node ID, peer list, listen addresses/ports, data directory. No hardcoded IPs.
- [x] Minimal logger with no global mutable state (logger passed explicitly). Fixed fields: timestamp, level, component; free-text message.
- [x] CI (GitHub Actions) building and testing in the same Docker image across all sanitizer presets.

**Exit criteria:** CI green on every preset.

## M2: Networking

- [ ] RAII wrappers for file descriptors and sockets.
- [ ] Nonblocking TCP listener/connector and an `epoll` event loop (single-threaded, explicit ownership).
- [ ] Message framing: frame encoder/decoder handling partial reads and writes; decoder fuzz/property tests.
- [ ] Connection lifecycle: connect, reconnect with backoff, idle/read timeouts, bounded outbound buffers (backpressure).
- [ ] Echo client/server demo.

**Exit criteria:** echo integration test passes under TSan, including forced partial writes and reconnects.

## M3: Cluster connectivity (intentionally thin)

- [ ] Node identity and handshake (protocol version, node ID, cluster ID validation).
- [ ] Persistent peer-to-peer connections between all configured nodes.
- [ ] Heartbeat exchange.
- [ ] Failure suspicion states `ALIVE → SUSPECT → DEAD` exposed for observation only (D5).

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
- [ ] `fsync` before responding wherever Raft requires durability.
- [ ] `currentTerm` / `votedFor` persisted atomically (write temp → `fsync` → rename → `fsync` dir).
- [ ] Recovery on startup.
- [ ] Crash tests: kill the process at random points during writes and verify recovered state.

**Exit criteria:** recovered state is always a valid prefix of acknowledged state; no double votes after restart.

## M6: Raft over real processes

- [ ] Wire the Raft core (M4) to networking (M2/M3) and storage (M5).
- [ ] Node lifecycle: `STARTING → FOLLOWER ⇄ CANDIDATE → LEADER → STOPPING`.
- [ ] Multi-process integration-test harness (Docker network).
- [ ] Failure injector v1: kill/restart nodes, partitions and packet delay/loss via `iptables` / `tc netem`.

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
- [ ] Load generator (`tools/load_generator`).
- [ ] Latency histograms: p50 / p95 / p99 / p99.9; consensus vs. local latency tracked separately.
- [ ] Baseline benchmarks, then profiling, then targeted optimizations (each with before/after numbers).
- [ ] `docs/performance.md` with reproducible methodology.

**Exit criteria:** reproducible benchmark results committed; bottlenecks documented.

## M12: AWS deployment

- [ ] Cost estimate and AWS Budget alerts **before** provisioning.
- [ ] Three EC2 instances on private networking, security groups locked down.
- [ ] Deployment via the Docker images; config without hardcoded IPs.
- [ ] Failure drills on the real cluster (leader kill, follower restart, partition).
- [ ] Prometheus/Grafana, log access, and an operations runbook.

**Exit criteria:** the Definition of Done in AGENTS.md §12 deployment section is satisfied.

---

## Changes relative to AGENTS.md §11

- **Storage split out** of the Raft milestone (M5) so durability bugs are tested in isolation.
- **Failure injection starts early:** simulated in M4, real processes in M6.
- **Client sessions / idempotency (M7)** precede leases, which depend on them.
- **Snapshots and Raft membership changes (M10)** added; required for long-running operation and adding nodes.
