# Distributed-Shard-Ownership-Coordination-System
Manage ownership of resources across a cluster of machines 

Implemented in Java 25 ([ADR-0004](docs/decisions/0004-implementation-language-java.md)). Consensus uses [Apache Ratis](https://ratis.apache.org) ([ADR-0005](docs/decisions/0005-consensus-apache-ratis.md)); the deployment target is a three-node cluster on GCP Compute Engine ([ADR-0006](docs/decisions/0006-deployment-gcp-compute-engine.md)).

Status: build, configuration, logging, the NIO networking layer, a node runtime that forms a Ratis group, a replicated state machine (linearizable registers, crash-safe snapshots), a failure-testing harness (fault injection in Docker, a linearizability checker), a client API with exactly-once sessions, ownership leases with fencing tokens, shard maps that assign shards to application workers, membership changes (`dsoc-admin`), and Prometheus metrics and benchmarks are implemented. A three-node cluster has been deployed on GCP Compute Engine with Terraform and benchmarked there ([docs/deployment.md](docs/deployment.md); results in [docs/performance.md](docs/performance.md)).

**Known limitation:** reads (`Read`, `GetOwner`) can be stale for a short window after a leader is deposed, because of a short-cut in Ratis's ReadIndex; writes, leases and fencing tokens are unaffected. See [docs/consensus.md](docs/consensus.md#commands-and-queries).

**Not done yet:**

- A fix and a failure test for the ReadIndex short-cut above.
- Power-loss durability testing. SIGKILL tests do not exercise `fsync` ([docs/failure-testing.md](docs/failure-testing.md)).
- Handling a follower that stops catching up: seen once in the chaos runs, probably a Ratis bug ([docs/failure-testing.md](docs/failure-testing.md#findings)).
- Lease tests with injected clock drift, and shard maps under node faults in the chaos harness.
- JVM sizing and Ratis tuning on the cloud VMs, each with before/after measurements.
- Partition drills and lease and fencing checks against the cloud cluster.
- Prometheus/Grafana dashboards and log access for the cloud cluster.

## Development

Requirements: JDK 25 (Gradle finds it through toolchains). The Gradle wrapper is included, so no separate Gradle install is needed.

```sh
./gradlew build             # compile, unit tests, integration tests, packaging
./gradlew test              # unit tests only
./gradlew integrationTest   # loopback TCP, in-process Ratis cluster, multi-process node tests, chaos tests (need Docker)
./gradlew installDist       # runnable scripts under */build/install/
```

Code compiles with `-Xlint:all -Werror` and Error Prone, and tests run with assertions enabled. CI runs `./gradlew check` on every push and pull request.

### Modules

| Module | Contents |
|--------|----------|
| `core` | Configuration parsing, logging |
| `protocol` | Protocol Buffers schemas (state-machine commands and snapshots) and generated code |
| `sharding` | Shard placement: rendezvous hashing and the resource-to-shard hash ([docs/sharding.md](docs/sharding.md)) |
| `networking` | NIO event loop, frame codec, TCP connections, reconnecting connector ([docs/networking.md](docs/networking.md)) |
| `consensus` | Apache Ratis integration and the replicated state machine: safety-checked settings, server, deterministic state, snapshots ([docs/consensus.md](docs/consensus.md)) |
| `client` | Java client library for the client API: sessions, retries, leader redirects, leases, ownership watches, `FencingGuard` for downstream resources, and `ShardWorker` for shard-map members ([docs/client-api.md](docs/client-api.md), [docs/lease-design.md](docs/lease-design.md)) |
| `node` | The `dsoc-node` application, including the client API server; multi-process tests |
| `chaos` | Failure testing: operation histories, a linearizability checker, and fault injection against nodes in Docker ([docs/failure-testing.md](docs/failure-testing.md)) |
| `benchmarks` | JMH microbenchmarks of the state machine, frame codec and placement |
| `observability` | Metrics registry, Prometheus text format and `/metrics` endpoint, JVM metrics; JDK only ([docs/performance.md](docs/performance.md)) |
| `tools` | `dsoc-admin` for membership changes ([docs/operations.md](docs/operations.md)); `dsoc-load`, a closed-loop load generator ([docs/performance.md](docs/performance.md)); the `dsoc-echo` demo; networking integration tests |

### Running on Linux

Builds run natively on macOS and Linux. To run the build in a Linux container, use the dev image (the chaos tests also run nodes in it, but are started from the host; see [docs/failure-testing.md](docs/failure-testing.md)):

```sh
scripts/dev image           # build the image (done automatically on first use)
scripts/dev gradle check    # run ./gradlew check in the container
scripts/dev shell           # interactive shell in the container
```

### Running a local three-node cluster

```sh
./gradlew :node:installDist
# First start of a brand-new cluster: --format creates each node's Raft storage.
for i in 1 2 3; do
  node/build/install/dsoc-node/bin/dsoc-node --config deployment/configs/localhost-3node/node$i.conf --format &
done
```

The nodes elect a leader within a few seconds (`leader is now node N` in the logs). Stop them with SIGTERM (`kill %1 %2 %3`). Restart them **without** `--format`; their state lives under `/tmp/dsoc/node<N>`. Delete that directory to start over.

Node configuration is described in [docs/configuration.md](docs/configuration.md), and storage formatting in [docs/consensus.md](docs/consensus.md). Applications use the client API on each node's `client_listen` address, through `dsoc.client.DsocClient` ([docs/client-api.md](docs/client-api.md)). There is no command-line client yet.

### Networking demo

```sh
./gradlew :tools:installDist
tools/build/install/dsoc-echo/bin/dsoc-echo server 127.0.0.1:9000 &
tools/build/install/dsoc-echo/bin/dsoc-echo client 127.0.0.1:9000 1000 512
```

Architecture decisions are recorded in [docs/decisions/](docs/decisions/).
