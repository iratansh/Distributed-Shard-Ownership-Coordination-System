# Development / build / test image.
#
# All builds and tests run inside this image (see docs/decisions/0001-dev-platform-docker.md).
# The repository is bind-mounted at /workspace; build trees live in a named volume at /build.

FROM ubuntu:24.04

ARG DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
        # Toolchains: GCC 13 is the default compiler; Clang 18 for sanitizers and tooling.
        build-essential \
        clang-18 \
        libclang-rt-18-dev \
        lld-18 \
        llvm-18 \
        clang-format-18 \
        clang-tidy-18 \
        # Build system
        cmake \
        ninja-build \
        pkg-config \
        git \
        ca-certificates \
        # Serialization
        protobuf-compiler \
        libprotobuf-dev \
        # Testing and benchmarking
        libgtest-dev \
        libgmock-dev \
        libbenchmark-dev \
        # Debugging
        gdb \
        # Failure injection (requires --cap-add=NET_ADMIN at runtime)
        iproute2 \
        iptables \
        iputils-ping \
        procps \
    && rm -rf /var/lib/apt/lists/*

# Unversioned names for the Clang tools.
RUN for tool in clang clang++ clang-format clang-tidy lld llvm-symbolizer; do \
        ln -sf "/usr/bin/${tool}-18" "/usr/local/bin/${tool}"; \
    done

WORKDIR /workspace
