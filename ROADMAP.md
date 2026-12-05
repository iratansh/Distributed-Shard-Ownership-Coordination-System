# Roadmap

Milestone breakdown derived from [AGENTS.md](AGENTS.md). Each bullet is intended to be roughly one PR-sized, independently testable increment.

Status legend: `[ ]` planned · `[~]` in progress · `[x]` done

---

## Cross-cutting decisions

| # | Decision | Rationale |
|---|----------|-----------|
| D0 | **Implementation language: Java 25 (LTS)**, built with Gradle. Replaced C++20 on 2026-12-01 ([ADR-0004](docs/decisions/0004-implementation-language-java.md)). | Developer fluency; memory safety; mature NIO, concurrency and tooling. Costs: GC pauses, no TSan equivalent, less layout control. Mitigations and measurements are planned in ADR-0004 and M10. |
| D1 | **Builds run natively with `./gradlew`; Linux-only work runs in Docker.** CI builds natively on Ubuntu. The Docker image is used for running on Linux and for failure injection (`iptables`/`tc`). (ADR-0001 as amended by ADR-0004.) | Java is portable, so the host build is the fast path; failure injection still needs Linux. |
| D2 | **Client wire format:** small custom frame header (magic, version, message type, length) + Protocol Buffers payload ([ADR-0002](docs/decisions/0002-wire-format.md)). Raft traffic uses Ratis's own transport. | Satisfies both "custom binary protocol with versioning" and "Protocol Buffers" from AGENTS.md. |
| D3 | **Consensus: Apache Ratis** (gRPC transport between peers), replacing the planned custom Raft on 2026-12-02 ([ADR-0005](docs/decisions/0005-consensus-apache-ratis.md)). Our coordination state machine is deterministic: no clock reads or randomness in `applyTransaction`; time enters only as leader-stamped values in commands. | Moves effort from re-implementing Raft to the coordination layer. Costs: no deterministic simulation of consensus, a heavy dependency, less control over the replication hot path. |
| D4 | **Fencing token = Raft log index of the ownership grant.** Ratis indexes are strictly increasing but not consecutive (Ratis writes its own metadata entries). | Strictly monotonic across leader changes and restarts by construction. |
| D5 | **Failure detection is advisory only.** Ratis detects leader failure for elections. Node liveness used for shard decisions (from Ratis follower info) never directly mutates safety-critical state; membership and ownership changes are committed through Ratis. | AGENTS.md §4.3 / §5.1. |
| D6 | **Deployment: three GCP Compute Engine VMs**, replacing AWS EC2 on 2026-12-02 ([ADR-0006](docs/decisions/0006-deployment-gcp-compute-engine.md)). | Project owner's choice; GCE is the direct equivalent of EC2, with no managed services as core dependencies. |

Each decision gets an ADR in `docs/decisions/` before the code that depends on it.

---

> **Language switch (2026-12-01):** M0–M2 were first built in C++20 and then ported to Java one-to-one, with equivalent tests ([ADR-0004](docs/decisions/0004-implementation-language-java.md)). The items below describe the Java implementation. The C++ version is in git history up to commit `31d2fc0`.
>
> **Ratis and GCP (2026-12-02):** the custom Raft milestones (simulated core, WAL, Raft over real processes, InstallSnapshot, membership changes) were replaced by Ratis integration (ADR-0005), and the deployment target moved to GCP (ADR-0006). Milestones from M3 on were renumbered.

## M0: Decisions and dev environment

- [x] Linux dev image (`deployment/docker/dev.Dockerfile`, Temurin JDK 25 + iproute2/iptables) and `scripts/dev` to run the build in it.
- [x] ADR-0001 dev platform (D1), ADR-0002 wire format (D2), ADR-0003 Raft core structure (since superseded by ADR-0005).
- [x] ADR-0004 implementation language (D0).
- [x] ADR-0005 consensus with Apache Ratis (D3), ADR-0006 deployment on GCE (D6).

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

Since ADR-0005 this layer carries the **client API** (served since M6); peer-to-peer Raft traffic goes through Ratis.

## M3: Node runtime on Ratis

- [x] `consensus` module: Ratis 3.3.1 dependencies (Gradle version catalog); mapping from `NodeConfig` to Ratis group, peers and properties (group ID from `cluster_id`, peer ID from `node_id`, server bound to `peer_listen`, storage under `<data_dir>/ratis/`).
- [x] Safety-relevant Ratis settings set explicitly and asserted at startup (ADR-0005 table).
- [x] SLF4J provider that writes Ratis logs into our log sink (no static loggers in our code; the installed sink is the one documented global).
- [x] `dsoc-node` runs a Ratis server with a placeholder counter state machine; node lifecycle `STARTING → RUNNING → STOPPING → STOPPED` (Raft roles from Ratis, leader changes logged); clean shutdown on SIGTERM.
- [x] Explicit storage formatting (`--format`): a node refuses to start on empty storage without it, and refuses to format existing storage. Not in the original plan; prevents a wiped node from rejoining and voting twice in a term.
- [x] In-process multi-server integration tests: leader election, replicated writes, leader shutdown → new leader, restarted server catches up, whole-cluster restart.
- [x] Multi-process integration tests (`node/src/integrationTest`) and `deployment/configs/localhost-3node` for running three nodes on one machine.
- [x] JDK 25 `sun.misc.Unsafe` warning from Ratis's shaded Netty: allowed with `--sun-misc-unsafe-memory-access=allow` in the launcher and test JVMs; re-check on every JDK upgrade.
- [x] Static analysis in the build: Error Prone 2.53.0 on every compile, findings fail the build.
- [ ] Deferred to M8: exposing membership and failure-suspicion information from Ratis (no consumer until shard rebalancing).

**Exit criteria:** three local `dsoc-node` processes form a Ratis group; killing the leader triggers re-election; restarting a node catches up. ✔ (Automated in `NodeProcessIntegrationTest` with SIGKILL of the leader; 5 consecutive passing runs. No network-fault injection yet; that is M5.)

## M4: Coordination state machine and durability

- [x] protobuf-java 4.36.2 (Gradle protobuf plugin) in a new `protocol` module, for replicated commands and, later, client messages. Generated code passes `-Xlint:all -Werror` and Error Prone unchanged.
- [x] Coordination state machine skeleton ([ADR-0007](docs/decisions/0007-replicated-state-machine.md)): `Command` envelope, deterministic `CoordinationState` (no Ratis, clocks or I/O), typed results. Rejections are returned as results, not failed futures. First command family: linearizable registers (write, compare-and-set, read, state digest), for the M5 linearizability checker.
- [x] Thread-safety of state-machine reads: read/write lock; applied index updated under the same lock as the state.
- [x] State-machine snapshots: checksummed file; temp → `force` → atomic rename → `force` directory → durable `.md5` completion marker; loaded on startup and on snapshot install; `snapshot_threshold` config key; newest 2 kept.
- [x] Ratis lifecycle handling (`PAUSED` during snapshot install). Not in the original plan; without it Ratis's apply thread fails after an install and the member shuts down (found by the install test).
- [x] Note: on macOS, `force` maps to `fsync`, which does not flush the drive's write cache (`F_FULLFSYNC`). Durability claims apply to Linux only.
- [x] Deterministic tests: 300 seeded random logs checked against an independent model, for identical replays, and for snapshot + remaining log == full replay.
- [x] Crash tests: simulated crash after every step of the snapshot write protocol, checked against Ratis's snapshot selection; multi-process SIGKILLs of random nodes during writes with snapshots every 8 entries (kills landed mid-snapshot in 3 of 5 runs).
- [x] Snapshot install on a lagging follower after the leader purged its log (in-process test).

**Exit criteria:** recovered state always equals replaying the committed log; snapshot/replay equivalence holds across randomized runs. ✔ (Unit equivalence over 300 seeds; in the random-crash test every replica's digest matches and every acknowledged write is readable; 5 consecutive passing runs. Durability verified on macOS only, where `fsync` is weaker; re-run on Linux in M5.)

## M5: Failure-testing harness

- [x] Multi-process harness: three `dsoc-node` processes, one per Docker container, on a private Docker network; clients on the host reach every node through published ports ([ADR-0008](docs/decisions/0008-failure-testing.md), [docs/failure-testing.md](docs/failure-testing.md)).
- [x] Failure injector v1: SIGKILL and restart, partitions (`iptables`), delay, jitter and packet loss (`tc netem`); a seeded random schedule targeting random nodes or the current leader, one fault at a time.
- [x] Process-pause injection (`SIGSTOP`/`SIGCONT`) standing in for long GC pauses.
- [x] Operation-history recording and an in-house linearizability checker for registers (Wing–Gong search with Lowe's memoization, per key; unknown outcomes; revisions learned from observations). Validated by model tests, 300 simulated linearizable executions, agreement with brute force on 20,000 small histories, and an end-to-end negative control (a stale read from an isolated node is rejected). The simulation test found a checker bug during development.
- [x] Replaces the deterministic consensus simulator of ADR-0003: Ratis is tested as a black box.
- [x] Node exits (status 70) when its Raft member stops on its own, detected by a lifecycle watchdog. Not in the original analysis: a failed snapshot does *not* stop the member (Ratis retries it after every entry), but an exception while applying an entry does.
- [x] M4 crash tests run on Linux (Ubuntu 24.04 container, Temurin 25): all suites pass. The first Linux run exposed a test bug: with slow JVM starts (6–8 s), the random-crash test killed a second node before the restarted one was up, so no majority was available. The test now waits for a restarted node before the next kill; 3 further runs passed. Note: SIGKILL leaves the page cache intact, so this does not test `fsync`; power-loss testing is still open.

**Exit criteria:** randomized fault schedules produce only linearizable histories; no acknowledged write is lost. ✔ (5 runs of 90 s: 22,000–34,000 operations each, 16–19 faults per run covering every fault type, 22–35 leader changes; every history linearizable, checked in about 0.1 s; replicas converged. One fault at a time on three nodes; see the coverage gaps in docs/failure-testing.md.)

## M6: Client API and idempotency

- [x] Client protocol over the M2 networking layer: ADR-0002 frames on `client_listen`, a handshake checking protocol version and cluster ID, request IDs with responses in any order ([ADR-0009](docs/decisions/0009-client-protocol-and-sessions.md), [docs/client-api.md](docs/client-api.md)). One event-loop thread per node; requests are submitted to Ratis without blocking.
- [x] Not-leader responses with a leader hint (no forwarding); followers serve linearizable reads.
- [x] Client sessions in the replicated state machine: `(session_id, sequence)` with the last result recorded; retries return it, stale sequences and expired sessions are rejected, never applied. Sessions are in snapshots and expire by a monotonic cluster time built from node-stamped command times (replicas never read clocks).
- [x] Linearizable reads via Ratis ReadIndex through the client API.
- [x] Consistency guarantee of every public operation documented ([docs/client-api.md](docs/client-api.md)).
- [x] Java client library (`client` module): sessions, keep-alives, same-sequence retries, leader redirects, "may have been applied" on failure.
- [x] The M5 chaos workload now runs through the client API.

**Exit criteria:** duplicate and retried requests across a leader change are applied exactly once (tested with the M5 harness). ✔ (A deterministic test resends an identical command to a new leader after killing the first, after an overwrite, and after a snapshot and a restart of every node: it returns the first result and never applies again. In 4 chaos runs through the client API, 12,000–22,000 operations each, every history was linearizable, so no retried command was applied twice. One of those runs failed convergence: a follower stopped catching up after two isolations, which looks like a Ratis bug; see below and docs/failure-testing.md.)

- [ ] Follow-up: a follower that stops catching up (seen once; leader's match index ahead of the follower's log, endless `INCONSISTENCY` heartbeats). Options: reproduce with Ratis debug logging and report upstream (related: RATIS-2523); leader-side detection with a leadership transfer as a workaround. Until then the chaos test can fail intermittently on convergence.

## M7: Leases and fencing

- [x] Replicated ownership state machine: `AcquireLease`, `RenewLease`, `ReleaseLease`, `GetOwner` (linearizable), plus the leader-only `ExpireLease` ([ADR-0010](docs/decisions/0010-leases-and-fencing.md), [docs/lease-design.md](docs/lease-design.md)).
- [x] Fencing tokens (D4: the grant's log index) returned by the client API; renewals keep the token.
- [x] Lease expiry decided on the leader with a monotonic clock (`LeaseKeeper`) and committed as `ExpireLease(token, renewed_at)`, which has no effect if the lease was renewed or re-granted since. Clients are told `valid_for_ms` = duration − (2 % + 100 ms), counted from their send time.
- [x] New-leader behaviour: every lease's timer restarts at full duration when a leader becomes ready.
- [x] `WatchOwnership`: current owner, then every applied change with its log index, refreshed every 2 s; `OwnershipWatcher` in the client library reconnects and drops older events.
- [x] Sample downstream resource: `FencingGuard` in the client library (admit and record the token atomically).
- [x] Clock, drift and process-pause assumptions documented (docs/lease-design.md).

**Exit criteria:** partition and pause tests never produce two owners with valid tokens accepted by the downstream resource. ✔ (`LeaseChaosIntegrationTest`: four holders competing for a fenced resource, pausing past their leases, under leader kills, pauses and isolations. In 4 runs of 60 s, 11–12 faults each, 24–38 grants and 21–29 holder pauses: no overlapping validity windows, and the resource never accepted a stale token after a newer one; it rejected 14–23 stale writes per run. A negative control with holders that over-trust their leases by 2 s is caught. In-process tests show a new leader waits a full duration after taking over.)

- [ ] Follow-up: inject clock-rate drift (the 2 % margin is an assumption, not yet tested), and run holders in separate processes and containers so they can be paused and partitioned like nodes.

## M8: Sharding

- [x] Rendezvous hashing placement, in a new `sharding` module ([ADR-0011](docs/decisions/0011-sharding.md) compares it with consistent hashing). The hash is fixed and pinned by tests against an independent implementation.
- [x] Configurable shard count per shard map (1–4096), and `max_concurrent_moves`.
- [x] Shard owners are application workers (decided with the project owner). Membership is a lease per worker, renewed as a heartbeat and expired only by the leader's monotonic timer.
- [x] Shard ownership transitions committed through Ratis: `OWNED → HANDING_OFF → RELEASED → OWNED(new)`, with the old owner's acknowledgement or a leader-timed handoff expiry; each grant's fencing token is its log index.
- [x] Controlled, rate-limited rebalancing driven by committed membership: deterministic, inside the replicated state, at most `max_concurrent_moves` handoffs at once.
- [x] Membership and failure-suspicion information from Ratis: `GetClusterStatus` (role, term, leader, applied index, per-peer last-contact times). Advisory only (D5).
- [x] `ShardWorker` in the client library: joins, renews, reports assigned and revoked shards, acknowledges handoffs, and stops using shards when its validity runs out.

**Exit criteria:** shard movement after a node failure is close to the theoretical minimum; unowned time is bounded and measured. ✔ (`ShardingIntegrationTest`, real `dsoc-node` processes, 64 shards, four workers with 3 s memberships, 4 runs: a crashed worker's 17 shards moved and nothing else, which is the minimum; unowned time per moved shard 2.9–3.9 s, within the bound of one membership duration plus one renewal interval; a joining worker took its 18 shards with at most 8 handoffs at once; no two workers' ownership of a shard ever overlapped. Unit tests check the rebalancer's invariants over 200 random histories.)

- [ ] Follow-ups: shard maps under node faults in the chaos harness; weighted placement for unequal workers; a shorter unowned time after crashes (members could watch the map instead of waiting for their next renewal).

## M9: Membership changes and long-term operation

- [x] Add/remove nodes through Ratis `setConfiguration` (joint consensus), with an operator command: `MembershipAdmin` and `dsoc-admin` (`members`, `add`, `remove`), compare-and-set against the leader's configuration ([ADR-0012](docs/decisions/0012-membership-and-log-retention.md), [docs/operations.md](docs/operations.md)). Ratis persists the configuration, so it survives purging and restarts.
- [x] A removed node exits with status 78 (`EX_CONFIG`), distinct from 70, so supervisors can be told not to restart it.
- [x] Snapshot installation on new or lagging nodes using the M4 snapshot format: a joining node and a follower that was down both install snapshots.
- [x] Ratis log purging after snapshots, tuned and tested: configurable segment size (`log_segment_kib`, default 8 MiB instead of Ratis's 32 MiB), purge up to the snapshot even while a follower is down, `snapshot_threshold` entries preserved for briefly lagging followers.
- [ ] Power-loss durability testing. Not done: LazyFS (drops unsynced writes on demand) is the plan, and Docker here supports the FUSE device it needs, but building it from its public source was not approved in this session. SIGKILL tests still do not exercise `fsync`.
- [x] Chaos schedules with overlapping faults, majority loss, client-side partitions (the leader cut off from clients) and a five-node cluster: `fiveNodesSurviveOverlappingFaultsAndMajorityLoss`.

**Exit criteria:** a fourth node joins under load and catches up via snapshot. ✔ (`MembershipProcessIntegrationTest`, real `dsoc-node` processes: a fourth node is added while clients write through the client API, in under a second, and catches up by installing a snapshot because the leader had purged its log; all four replicas' digests match. In-process tests add a member under load, remove the leader, restart every node after a change, and keep the log bounded while a follower is down. Five-node aggressive chaos, 4 runs of 60–90 s: every history linearizable, including runs with majority loss, overlapping faults and the leader cut off from clients.)

## M10: Observability and performance

- [x] Prometheus metrics endpoint, including Ratis's own metrics ([ADR-0013](docs/decisions/0013-metrics-and-benchmarks.md)).
- [x] Load generator (`dsoc-load`, in the `tools` module).
- [x] `benchmarks` module with JMH; profiling with JDK Flight Recorder. (async-profiler not used: JFR answered the questions so far.)
- [x] Commit-latency breakdown: client path (our NIO layer), waiting for Ratis, Ratis log flush, state-machine apply.
- [ ] Ratis tuning (batching, flush, election timeouts vs measured GC pauses), each with before/after numbers. Deferred to M11: on one laptop with loopback and macOS `fsync`, tuning results would not carry over. Nodes accept `-Ddsoc.ratis.<key>=<value>` for these experiments, still subject to the safety check.
- [x] GC behaviour: pause logging, allocation profiling, ZGC vs G1 comparison under load.
- [x] Evaluate NIO overheads found by profiling: none found worth changing (the node's own time is under 0.2 ms of 10–50 ms).
- [x] Only if measurements justify it: a custom Ratis `RpcFactory` over our NIO layer. Not justified: replication time is dominated by log flushes, not transport.
- [x] Latency histograms: p50 / p95 / p99 / p99.9; consensus vs. local latency tracked separately.
- [x] `docs/performance.md` with reproducible methodology.
- [ ] Found in M10: Ratis's ReadIndex answers without a fresh leadership check when the commit index has not advanced, so a deposed leader can serve stale reads for a window ([consensus.md](docs/consensus.md#commands-and-queries)). Needs a fix and a failure test.

**Exit criteria:** reproducible benchmark results committed; bottlenecks documented.

## M11: GCP deployment

Provisioned with Terraform, using whichever GCP services the deployment needs (AGENTS.md §7, [ADR-0014](docs/decisions/0014-terraform-and-gcp-services.md), amending ADR-0006). Guide and cost estimate: [docs/deployment.md](docs/deployment.md).

- [x] Cost estimate (machine type, disks, network): about CA$0.10 an hour for three e2-small nodes while the cluster exists.
- [x] A Cloud Billing budget with alerts, created by Terraform before any VM.
- [x] Terraform in `deployment/gcp/terraform/`: custom-mode VPC, Cloud NAT, three e2 VMs without external IPs, firewall rules by network tag, SSH through IAP. `up.sh` creates a cluster with one command and `down.sh` deletes it.
- [x] Docker image (`eclipse-temurin:25-jre`) pushed to Artifact Registry; `member` entries use GCE internal DNS names; explicit bootstrap (no automatic formatting of replaced disks).
- [x] First deployment (2026-12-03): cluster formed on first boot, benchmarked, resized, drilled and destroyed. The steps of `up.sh` were run one at a time; the script itself has not been run end to end yet.
- [x] Persistent Disk for `data_dir`; Raft log fsync on `pd-balanced` measured at 0.64 to 1.03 ms median (docs/performance.md).
- [ ] JVM sizing for small e2 VMs. Measured: on e2-small the leader's G1 pauses reach about 240 ms (starved of CPU), and on e2-standard-2 they are still 31 ms on average. Heap and GC settings are still to tune.
- [x] Benchmarks from a load-generator VM inside the VPC, on e2-small and e2-standard-2 (docs/performance.md).
- [ ] Ratis tuning deferred from M10, now on real disks and network.
- [x] Leader-kill drill: 10 kills, 0 failed requests, clients stalled 2.3 to 3.8 s. All nodes were also restarted together (by the resize).
- [ ] Partition drills via `iptables` on the VMs, and lease and fencing checks against the real cluster.
- [ ] Prometheus/Grafana, log access, and an operations runbook for the cloud cluster.

**Exit criteria:** the Definition of Done in AGENTS.md §12 deployment section is satisfied.

---

## Changes relative to AGENTS.md §11

- **Consensus via Apache Ratis** (ADR-0005): the custom Raft, WAL and simulator milestones were removed; Ratis integration (M3), state-machine durability (M4) and black-box failure testing (M5) took their place.
- **Failure injection before client features:** the M5 harness exists before the client API, leases and sharding, which are all tested with it.
- **Client sessions / idempotency (M6)** precede leases, which depend on them.
- **Membership changes (M9)** added; required for long-running operation and adding nodes.
- **Implementation language** changed from C++ to Java after M2 (ADR-0004); **deployment** moved from AWS to GCP (ADR-0006), provisioned with Terraform (ADR-0014). AGENTS.md was updated to match.
