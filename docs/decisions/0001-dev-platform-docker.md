# ADR-0001: Build and test inside a Linux Docker image

- **Status:** Amended by [ADR-0004](0004-implementation-language-java.md)
- **Date:** 2026-11-28

> **Amendment (2026-12-01):** After the switch to Java (ADR-0004), builds and tests run natively with `./gradlew` on macOS and Linux, and CI builds natively on an Ubuntu runner. The Docker image is kept, now based on `eclipse-temurin:25-jdk`, for running the build on Linux and for failure injection (`iptables` / `tc netem`, ROADMAP M6), which still needs Linux. The C++-specific reasoning below (epoll, sanitizer toolchains, CMake build volumes) is historical.
>
> **Amendment (2026-12-02):** Deployment moved from AWS EC2 to GCP Compute Engine ([ADR-0006](0006-deployment-gcp-compute-engine.md)). Mentions of EC2 below read as "the deployment VMs" (GCE e2 machines are x86-64).

## Context

The system targets Linux. Two parts of the design depend on Linux-only features:

- The networking layer is built on `epoll` (AGENTS.md §4.7).
- Failure injection uses `iptables` and `tc netem` to simulate partitions, delay and packet loss (AGENTS.md §8.3).

The primary development machine runs macOS, which has neither. The sanitizer toolchain (ASan, UBSan, TSan) also behaves differently on macOS than on Linux.

## Problem

Where do builds and tests run, so that local results match CI and the AWS deployment?

## Considered alternatives

1. **Native macOS builds with a kqueue backend next to epoll.** Fast local builds, but we would maintain two I/O backends and the macOS one would never be deployed. Failure injection would still need Linux.
2. **A full Linux VM (Lima, UTM, a cloud dev box).** Matches Linux closely, but it adds another environment to set up and keep in sync with CI.
3. **A Linux Docker image for every build and test.** One image definition is used for local development, CI and, later, deployment.

## Decision

All builds and tests run inside the image defined in `deployment/docker/dev.Dockerfile` (Ubuntu 24.04, GCC 13, Clang 18, CMake, Ninja, Protocol Buffers, GoogleTest, Google Benchmark, iproute2, iptables). `scripts/dev` wraps the common commands.

- The repository is bind-mounted at `/workspace`.
- Build trees live in a named Docker volume (`dsoc-build`) mounted at `/build`, so build artifacts are never written to the host tree.
- There is no kqueue or other non-Linux I/O backend.

## Tradeoffs

- Builds go through a container, which adds startup cost and bind-mount I/O overhead.
- On Apple Silicon the container is `linux/arm64`, while EC2 may be `x86_64`. Architecture-specific behaviour (memory ordering, alignment, performance) must be checked on the deployment architecture. Benchmark numbers from the dev machine do not count as deployment numbers.
- Docker Desktop runs a LinuxKit VM kernel, which can differ from the EC2 kernel (for example in `tc netem` support or TSan's memory-layout requirements).
- IDEs on the host don't see `/build/.../compile_commands.json` directly. It can be copied out of the volume if needed.

## Consequences

- CI uses the same image, so CI and local runs match.
- Failure-injection tests need `--cap-add=NET_ADMIN`. They will be added in the multi-process harness (ROADMAP M6), not in the default `scripts/dev` invocation.
- The base image is pinned by tag (`ubuntu:24.04`). Pinning by digest can come later if reproducibility problems show up.
