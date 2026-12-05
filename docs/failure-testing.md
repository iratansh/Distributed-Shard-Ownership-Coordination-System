# Failure testing

How the system is tested under faults (ROADMAP M5). Design and alternatives: [ADR-0008](decisions/0008-failure-testing.md).

## What runs where

| Test | Where | Faults | Checks |
|---|---|---|---|
| `CoordinationStateTest` (consensus, unit) | in-process | none (deterministic replay) | replay and snapshot equivalence over 300 seeded logs |
| `SnapshotFileTest` (consensus, unit) | in-process | simulated crash after every step of a snapshot write | the newest complete snapshot is always readable |
| `ConsensusServerIntegrationTest` | Ratis servers in one JVM | stop/restart, lagging follower, a member that fails while applying | convergence, snapshot install, member-failure detection |
| `NodeProcessIntegrationTest` | `dsoc-node` processes on the host | SIGKILL of random nodes (leaders included) during writes, SIGTERM | identical digests, every acknowledged write readable |
| `ClientApiIntegrationTest` (node) | `dsoc-node` processes on the host | leader kill, full-cluster restart with snapshots | an identical retried command is never applied twice (M6) |
| `LeaseIntegrationTest` (consensus) | Ratis servers in one JVM | leader stop during a lease | expiry no earlier than the duration; only the leader times leases; a new leader waits a full duration |
| `LeaseApiIntegrationTest` (node) | `dsoc-node` processes on the host | SIGKILL of the leader | lease API, tokens, watches; a lease survives a leader crash and is waited out |
| `LeaseChaosIntegrationTest` | `dsoc-node` processes in Docker containers | the chaos faults below, plus lease holders that pause past their leases | no two holders' validity windows overlap; the fenced resource never accepts a stale token after a newer one (M7) |
| `ShardMapsTest` (consensus, unit) | in-process | random membership changes, stale tokens | rebalancer invariants after every command; convergence to rendezvous placement |
| `ShardMapIntegrationTest` (consensus) | Ratis servers in one JVM | silent members, unacknowledged handoffs | expiry no earlier than the duration; handoffs time out after the owner's duration |
| `ShardingIntegrationTest` (node) | `dsoc-node` processes + in-process workers | a worker crash; a worker join | exactly the crashed worker's shards move; unowned time measured and bounded; ≤ `max_concurrent_moves` handoffs; no overlapping ownership (M8) |
| `MembershipIntegrationTest` (consensus) | Ratis servers in one JVM | membership changes under load, leader removal, full restart | a new member installs a snapshot and converges; the persisted configuration wins |
| `MembershipProcessIntegrationTest` (node) | `dsoc-node` processes | a fourth node joins under client load; a node is removed | the M9 exit criterion; a removed node exits with status 78 |
| `ChaosIntegrationTest` | `dsoc-node` processes in Docker containers (3, and 5 in the aggressive scenario) | SIGKILL, SIGSTOP pauses, partitions, delay and loss; aggressive: majority loss, overlapping faults, leader cut off from clients | **linearizability** of the recorded history (through the client API since M6), identical digests, no node died |
| `LinearizabilityCheckerTest` (chaos, unit) | in-process | — | the checker itself (see below) |

## Running the chaos tests

They need Docker (Docker Desktop on macOS, or a Docker engine on Linux) and are started from the host, which drives the containers with the `docker` CLI. Without Docker, they are skipped, and that includes runs inside the dev container (`scripts/dev gradle check`), which has no Docker CLI.

```sh
./gradlew :chaos:integrationTest                       # 30 s of faults + the negative control
./gradlew :chaos:integrationTest -Pchaos.seconds=300   # a longer run
./gradlew :chaos:integrationTest -Pchaos.seed=42       # the same fault schedule again
```

The first run builds the `dsoc-dev` image from `deployment/docker/dev.Dockerfile`; later runs reuse it. Each run leaves a directory under `chaos/build/chaos/run-<seed>/`:

- `report.txt`: operation counts by kind and outcome, the verdict, and every fault with its duration.
- `history.txt`: every operation, one per line: `#id p<client> <key> <KIND>(<args>) = <result>  [invoke, complete]` (nanoseconds; `inf` for unknown outcomes).
- `n<id>-<launch>.log`: each node process's log, one file per launch.
- `n<id>.conf`: node configurations.

A failure prints the seed and the checker's explanation: the operation that could not be linearized, the possible register states at that point, and the concurrent operations.

## Faults

One fault at a time, each healed before the next, with healthy intervals of 0.5–2.5 s:

| Fault | How | Typical duration |
|---|---|---|
| Kill a random node, or the leader | `pkill -KILL` in the container, restart without `--format` | 1–5 s down |
| Pause a random node, or the leader | `pkill -STOP` / `-CONT` (like a GC pause longer than the 1–2 s election timeout) | 1–5 s |
| Isolate a random node, or the leader | `iptables -A INPUT -s <peer> -j DROP` on both sides | 1–5 s |
| Slow network | `tc qdisc ... netem delay D jitter D/2 loss L%` on every node, D = 20–120 ms, L = 0–9 % | 1–5 s |

Clients are never partitioned from nodes in the default schedule. That is deliberate: an isolated leader keeps receiving client requests.

**Aggressive schedule** (`fiveNodesSurviveOverlappingFaultsAndMajorityLoss`, five nodes, ROADMAP M9) adds: killing a majority at once, two node faults at once on different nodes, and cutting the leader off from clients (but not from its peers). The cluster is unavailable while a majority is down; the test requires linearizability and convergence all the same, and a lower rate of progress.

## What is checked

- **Linearizability** of all reads, writes and compare-and-sets, per key, including operations whose outcome is unknown (they may take effect later, or never). This covers "no acknowledged write is lost": a lost write makes a later read non-linearizable.
- **Convergence:** after healing, every replica reports the same state digest at the same index.
- **Liveness, loosely:** the workload completes at least 20 operations per second of faults, and every node is still running at the end.

### How the checker is validated

A checker that accepts everything would make every test pass. So:

- hand-written histories for each model rule;
- 300 simulated linearizable executions, with lost replies and late effects, must all be accepted;
- on 20,000 small random histories, the checker must agree with an exhaustive search using an independently written model;
- the **negative control** (`detectsStaleReadsFromAnIsolatedNode`) produces a real anomaly from the real cluster (a stale read from an isolated node) and the checker must reject it.

The lease checker (`LeaseChecker`) has unit tests for each rule, and its own negative control (`detectsHoldersThatOvertrustTheirLeases`): holders that trust their leases 2 s longer than the cluster said must produce overlapping windows, and do.

### Repeated lease runs

`scripts/lease-chaos-runs.sh 40` ran the lease chaos test 40 times with fresh seeds on 2026-12-03. The setup was the local one: 3 nodes in Docker, 4 holders, 2 s leases, 30 s of faults per run. Raw rows: [`docs/performance/lease-chaos-runs.tsv`](performance/lease-chaos-runs.tsv).

| | Total over 39 checked runs |
|---|---:|
| Ownership grants | 528 |
| Writes accepted by the fenced resource | 11,896 |
| Stale writes rejected by fencing (holders that resumed after their lease expired) | 304 (2 to 12 per run) |
| Holder pauses past the lease | 447 |
| Faults injected (the default schedule: process kills and pauses, partitions, slow network) | 231 |
| **Overlapping validity windows, or stale tokens accepted** | **0** |

Run 4 failed before producing a report, so there was no history to check. Its cause is unknown: the version of the script used then did not keep logs, and it now keeps those of failed runs. It is counted as excluded, not as a pass.

## Not yet covered

- Partitions that split clients from a majority (only a single node is cut off from clients); client crashes.
- Clock faults (rate drift, wall-clock jumps). Leases depend only on monotonic clocks advancing at similar rates (ADR-0010); drift is not injected, so the 2 % margin is untested.
- Disk faults and power loss. SIGKILL leaves the page cache intact, so `fsync` durability is not exercised by any test (see [consensus.md](consensus.md)). The plan is LazyFS, which drops unsynced writes on demand; Docker here supports the FUSE it needs, but building it was not done (ROADMAP M9).
- Client-side faults: the client library itself is not crashed or paused mid-command.
- Determinism: the seed fixes the fault schedule but not timing, so a failing run cannot be replayed exactly.

## Findings

- **M5:** the random-crash test assumed one node down at a time, which did not hold where JVMs start slowly (Linux container); fixed in the test.
- **M6: a follower that stopped catching up.** In 1 of 4 chaos runs through the client API, node 1 never caught up after being isolated twice. The leader (node 3, itself restarted earlier) recorded node 1 as having entries up to 11,113, but node 1's log ended at 11,103. On every heartbeat node 1 replied `INCONSISTENCY` asking for 11,104, and the leader kept its `nextIndex` at 11,114 because Ratis never moves it below the recorded match index + 1. It sent only heartbeats, about every 5 s, for more than a minute until the test ended. Safety held: the history was linearizable and no command was applied twice. But the cluster was silently running on two nodes.
  - Likely a Ratis log-appender bug in the family of [RATIS-2523](https://issues.apache.org/jira/browse/RATIS-2523), which is open with no fixed release; Ratis 3.3.1 is the latest release.
  - Not reproduced on purpose: `StuckFollowerProbe` (`-Pchaos.probe=true`) isolated a follower under load 12 times without getting stuck. The failing run also involved a restarted leader and a snapshot taken while catching up.
  - The convergence check fails the chaos test when this happens, and reports the index the node is stuck at.
