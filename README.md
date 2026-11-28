# Distributed-Shard-Ownership-Coordination-System
Manage ownership of resources across a cluster of machines 

## Development

All builds and tests run inside a Linux Docker image (see [ADR-0001](docs/decisions/0001-dev-platform-docker.md)). Docker is the only host requirement.

```sh
scripts/dev image           # build the dev image (done automatically on first use)
scripts/dev build [preset]  # configure + build
scripts/dev test [preset]   # build + run tests
scripts/dev check           # build + test every preset
scripts/dev shell           # interactive shell in the container
scripts/dev clean           # delete the build volume
```

Presets (see [CMakePresets.json](CMakePresets.json)):

| Preset | Compiler | Purpose |
|--------|----------|---------|
| `debug` (default) | GCC | Day-to-day development |
| `release` | GCC | Optimized build |
| `asan` | Clang | AddressSanitizer + UndefinedBehaviorSanitizer |
| `tsan` | Clang | ThreadSanitizer |

All presets compile with strict warnings and `-Werror`. CI runs all four on every push and pull request.

Node configuration is described in [docs/configuration.md](docs/configuration.md).

Architecture decisions are recorded in [docs/decisions/](docs/decisions/).
