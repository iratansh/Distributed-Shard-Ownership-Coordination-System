# Distributed-Shard-Ownership-Coordination-System
Manage ownership of resources across a cluster of machines 

## Development

All builds and tests run inside a Linux Docker image (see [ADR-0001](docs/decisions/0001-dev-platform-docker.md)). Docker is the only host requirement.

```sh
scripts/dev image   # build the dev image (done automatically on first use)
scripts/dev build   # configure + build
scripts/dev test    # build + run tests
scripts/dev shell   # interactive shell in the container
scripts/dev clean   # delete the build volume
```

Architecture decisions are recorded in [docs/decisions/](docs/decisions/).
