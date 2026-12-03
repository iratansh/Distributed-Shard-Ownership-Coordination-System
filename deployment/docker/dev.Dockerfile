# Linux environment for running the build and tests on Linux from a non-Linux
# host, and for failure injection (iptables / tc netem) in later milestones.
#
# Day-to-day builds run natively with ./gradlew (see
# docs/decisions/0004-implementation-language-java.md). The repository is
# bind-mounted at /workspace; Gradle caches live in a named volume.

FROM eclipse-temurin:25-jdk-noble

ARG DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
        git \
        # Failure injection (requires --cap-add=NET_ADMIN at runtime)
        iproute2 \
        iptables \
        iputils-ping \
        procps \
    && rm -rf /var/lib/apt/lists/*

ENV GRADLE_USER_HOME=/gradle-home
WORKDIR /workspace
