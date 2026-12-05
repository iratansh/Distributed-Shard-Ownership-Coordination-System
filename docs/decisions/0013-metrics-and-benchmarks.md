# ADR-0013: Metrics without a metrics library; JMH and a closed-loop load generator

- **Status:** Accepted
- **Date:** 2026-12-03

## Context

ROADMAP M10 and AGENTS.md §6 ask for Prometheus metrics (including Ratis's), latency distributions (p50 to p99.9), consensus and local latency measured separately, microbenchmarks, and documented, reproducible results. AGENTS.md §3 asks to avoid unnecessary dependencies, and §6.4 never to fabricate or overstate numbers.

## Problem

1. How does a node expose metrics?
2. How are latency distributions measured end to end, and how is consensus time separated from the rest?
3. How are hot paths benchmarked?

## Considered alternatives

- **Prometheus Java client or Micrometer.** Mature, but a dependency (and, for Micrometer, an abstraction layer) for what is a few hundred lines: counters, gauges, fixed-bucket histograms and a text format.
- **Ratis's Dropwizard registries for everything.** Already present, but they are Ratis's, global per JVM, and expose sliding-window timers rather than cumulative histograms.
- **Server-side histograms for percentiles.** Bucketed: p99.9 would be interpolated between bucket bounds.
- **Open-loop load (fixed arrival rate).** Avoids coordinated omission, but needs an asynchronous client; the M6 client is blocking.

## Decision

- **`observability` module, JDK only:** a `Metrics` registry (counters on `LongAdder`, gauges read at scrape time, cumulative histograms with latency buckets from 50 µs to 10 s), the Prometheus text format, and `MetricsServer` on the JDK's HTTP server, on its own thread, enabled by `metrics_listen`. The registry is passed explicitly to components; `Metrics.NOOP` for code that does not care.
- **What nodes record:** per-operation request latency on the node (`dsoc_client_request_seconds{op}`), time waiting for Ratis (`dsoc_raft_request_seconds{kind}`), state-machine apply and snapshot time, request outcomes, connections, Raft role, term and applied index, JVM (heap, GC count and time, allocation, threads, CPU, resident memory on Linux), and Ratis's own registries, exported read-only.
- **`dsoc-load`:** a closed-loop generator. Every latency in the measured window is recorded exactly, so percentiles are exact for the run. It also scrapes node metrics before and after, and reports mean time per request by stage (on the node, in Ratis, applying), which separates consensus time from the rest.
- **`benchmarks` module with JMH** for single-JVM hot paths (state apply, snapshot encoding, frame codec, placement).
- **Ratis experiments through system properties:** `-Ddsoc.ratis.<key>=<value>` on a node sets a Ratis property after the node's own settings and before the safety check, so tuning can be measured without a configuration key per knob, and without being able to weaken the pinned safety settings.
- **Results are files in the repository** (`docs/performance/`), produced by documented commands, with the machine and configuration they came from.

## Tradeoffs

- **Coordinated omission.** Closed-loop latencies are latencies at a given concurrency; under overload they understate what an open-loop client would see.
- **Histogram resolution on the node.** Server-side percentiles come from buckets; the exact percentiles come from the load generator.
- **Our own metrics code** must be tested and maintained; it is small, and has tests for the format and the server.
- **Single-machine numbers.** Until the GCP deployment (M11), measurements come from one machine with every node on loopback: they show relative costs and bottlenecks, not cluster performance, and are labelled that way.

## Consequences

- `docs/performance.md` holds the methodology, the commands, and every result with its environment.
- Optimizations (M10 onwards) must be justified by a before/after measurement with these tools.
- The first measurements found that latency is dominated by Raft log flushes inside Ratis, and found a stale-read short-cut in Ratis's ReadIndex. Both are recorded in `docs/performance.md`; the second is also in `docs/consensus.md` and ROADMAP.md.
