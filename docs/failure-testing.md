# Failure testing

How the system is tested under faults (ROADMAP M5). Design and alternatives: [ADR-0008](decisions/0008-failure-testing.md).

## What runs where

| Test | Where | Faults | Checks |
|---|---|---|---|
| `CoordinationStateTest` (consensus, unit) | in-process | none (deterministic replay) | replay and snapshot equivalence over 300 seeded logs |
| `SnapshotFileTest` (consensus, unit) | in-process | simulated crash after every step of a snapshot write | the newest complete snapshot is always readable |
| `ConsensusServerIntegrationTest` | Ratis servers in one JVM | stop/restart, lagging follower, a member that fails while applying | convergence, snapshot install, member-failure detection |
| `NodeProcessIntegrationTest` | `dsoc-node` processes on the host | SIGKILL of random nodes (leaders included) during writes, SIGTERM | identical digests, every acknowledged write readable |
| `ChaosIntegrationTest` | `dsoc-node` processes in Docker containers | SIGKILL, SIGSTOP pauses, partitions, delay and loss | **linearizability** of the recorded history, identical digests, no node died |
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

Clients are never partitioned from nodes. That is deliberate: an isolated leader keeps receiving client requests.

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

## Not yet covered

- Several faults at once, losing a majority, and clusters larger than three nodes.
- Partitions between clients and nodes; client crashes.
- Clock faults (skew, jumps). Not needed until time enters the state machine with leases (M7).
- Disk faults and power loss. SIGKILL leaves the page cache intact, so `fsync` durability is not exercised by any test (see [consensus.md](consensus.md)).
- Duplicate requests across server restarts. Ratis's retry cache does not survive a restart; client sessions (M6) close that gap, and the checker would report a write applied twice.
- Determinism: the seed fixes the fault schedule but not timing, so a failing run cannot be replayed exactly.
