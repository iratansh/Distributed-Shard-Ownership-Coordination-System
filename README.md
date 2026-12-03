# Distributed-Shard-Ownership-Coordination-System
Manage ownership of resources across a cluster of machines 

Implemented in Java 25 ([ADR-0004](docs/decisions/0004-implementation-language-java.md)). Consensus uses [Apache Ratis](https://ratis.apache.org) ([ADR-0005](docs/decisions/0005-consensus-apache-ratis.md)); the deployment target is a three-node cluster on GCP Compute Engine ([ADR-0006](docs/decisions/0006-deployment-gcp-compute-engine.md)).

Status: build, configuration, logging and the NIO networking layer are implemented. The Ratis-backed node runtime, leases, fencing and sharding are planned; see [ROADMAP.md](ROADMAP.md).

## Development

Requirements: JDK 25 (Gradle finds it through toolchains). The Gradle wrapper is included, so no separate Gradle install is needed.

```sh
./gradlew build             # compile, unit tests, integration tests, packaging
./gradlew test              # unit tests only
./gradlew :tools:integrationTest   # multi-threaded loopback TCP tests
./gradlew installDist       # runnable scripts under */build/install/
```

Code compiles with `-Xlint:all -Werror` and tests run with assertions enabled. CI runs `./gradlew check` on every push and pull request.

### Modules

| Module | Contents |
|--------|----------|
| `core` | Configuration parsing, logging |
| `networking` | NIO event loop, frame codec, TCP connections, reconnecting connector ([docs/networking.md](docs/networking.md)) |
| `node` | The `dsoc-node` application |
| `tools` | The `dsoc-echo` demo; networking integration tests |

### Running on Linux

Builds run natively on macOS and Linux. To run the build in a Linux container (and, from milestone M5, for failure injection with `iptables`/`tc`), use the dev image:

```sh
scripts/dev image           # build the image (done automatically on first use)
scripts/dev gradle check    # run ./gradlew check in the container
scripts/dev shell           # interactive shell in the container
```

### Running a node

```sh
./gradlew :node:installDist
node/build/install/dsoc-node/bin/dsoc-node --config deployment/configs/local-3node/node1.conf
```

Node configuration is described in [docs/configuration.md](docs/configuration.md). The Ratis-backed node runtime starts in milestone M3; for now the binary validates its configuration and exits.

### Networking demo

```sh
./gradlew :tools:installDist
tools/build/install/dsoc-echo/bin/dsoc-echo server 127.0.0.1:9000 &
tools/build/install/dsoc-echo/bin/dsoc-echo client 127.0.0.1:9000 1000 512
```

Architecture decisions are recorded in [docs/decisions/](docs/decisions/). The milestone plan is in [ROADMAP.md](ROADMAP.md).
