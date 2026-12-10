# Performance

Methodology and measured results ([ADR-0013](decisions/0013-metrics-and-benchmarks.md)). Every number here was produced by the commands shown, on the machine described; raw results are in [`docs/performance/`](performance/).

> **Scope.** The results before the GCE section come from **one machine**: an Apple M2 Pro laptop (10 cores, 16 GiB), macOS, JDK 25.0.2 (Temurin), with every node a separate JVM on loopback. They show relative costs and where time goes. They are **not** distributed-cluster performance: there is no network latency between nodes, `fsync` on macOS does not flush the drive cache, and all nodes share the CPU. Cluster results from three GCE VMs are in [GCE cluster](#gce-cluster).

## Tools

| Tool | What it measures | Command |
|---|---|---|
| JMH (`benchmarks` module) | Single-JVM hot paths: state apply, snapshots, frame codec, placement | `./gradlew :benchmarks:jmh -Pjmh.args="-rf json -rff results.json"` |
| `dsoc-load` (`tools` module) | End-to-end latency and throughput through the client API, closed loop, exact percentiles | see [Cluster latency](#cluster-latency) |
| Node metrics (`metrics_listen`) | Per-stage time on the nodes: request handling, Ratis, apply; JVM and GC; Ratis's own metrics | `curl http://<node>:<port>/metrics` |

## Microbenchmarks (JMH)

`./gradlew :benchmarks:jmh`, 1 fork, 3 × 2 s warm-up, 5 × 2 s measurement (10 for the rerun). Average time per operation; the error is JMH's 99.9 % confidence interval. Raw: [`jmh-results.json`](performance/jmh-results.json), [`jmh-rerun.json`](performance/jmh-rerun.json).

| Benchmark | Result | Notes |
|---|---|---|
| Apply a 100-byte register write (encode + decode + apply) | 230 ± 7 ns | `StateBenchmark.applyWrite` |
| The same inside a client session | 340 ± 8 ns | Session handling, recording the result for retries, costs about 110 ns. |
| Snapshot of 10,000 registers (capture + encode) | 0.76 ± 0.19 ms | Taken on Ratis's apply thread under the read lock: applies wait this long. |
| Restore 10,000 registers from a snapshot | 3.4 ± 0.1 ms | |
| Encode a frame header | 1.7 ns | |
| Decode 16 frames of 64 B / 1 KiB | 525 ± 132 / 1,243 ± 35 ns | ≈ 33 / 78 ns per frame, including a payload view object per frame. |
| Rendezvous owner among 4 / 64 members | 326 ± 5 ns / 4.2 ± 0.2 µs | Linear in members (one hash each). Only computed on membership changes. |
| `shardOf(resource)` | 27–33 ns, ± 50 % | Noisy: the benchmark allocates a string per call, and GC dominates. |

What these say: the state machine's own work (a few hundred nanoseconds per command) and the frame codec are negligible next to a network round trip and an `fsync`; snapshots of large states pause applies for milliseconds.

## Cluster latency

Three `dsoc-node` processes on the machine above, each with its own data directory on the internal SSD, and `dsoc-load` as a fourth process:

```sh
scripts/bench-local.sh g1 1 4 16 64                          # default collector (G1)
NODE_OPTS=-XX:+UseZGC scripts/bench-local.sh zgc 1 4 16 64
MIX=read=100 scripts/bench-local.sh g1-readonly 1 16
```

Each run: 5 s warm-up, then 20 s measured, closed loop (each client sends its next request when the previous one returns), 1,000 keys, 100-byte values, 60 % writes, 30 % linearizable reads, 10 % compare-and-set, every client in its own session. Raw rows: [`local.tsv`](performance/local.tsv) (label, clients, operation, ops/s, errors, p50, p95, p99, p99.9, max, mean; milliseconds). Console output, including the per-stage breakdown and pause statistics: [`local-console.txt`](performance/local-console.txt). A node's metrics at the end of each run: `metrics-<label>.txt`.

### Throughput and latency (G1)

| Clients | ops/s | Write p50 | p95 | p99 | p99.9 | Read p50 | p99 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 10 | 10.2 ms | 14.5 ms | 17.3 ms | 20.1 ms | 510 ms | 526 ms |
| 4 | 133 | 28.0 | 43.9 | 140 | 192 | 26.0 | 145 |
| 16 | 465 | 35.1 | 48.1 | 62.2 | 156 | 32.9 | 57.7 |
| 64 | 1,498 | 43.0 | 57.9 | 67.8 | 135 | 40.6 | 62.1 |

No errors in any run. **Variance is large on this machine:** the same 64-client configuration gave 1,412, 1,498 and 1,540 ops/s in three separate runs, and between 1,437 and 3,033 ops/s in the interleaved runs [below](#one-ratis-setting-appender-wait-time). During these runs Docker Desktop's idle VM used about 90 % of one core and Spotlight was indexing (load average about 10 on 10 cores), and the three nodes, the load generator and everything else share the CPU. Treat differences under about 2× as noise unless they repeat.

### Where the time goes

`dsoc-load` scrapes every node's metrics before and after the measured window and divides the change in each histogram's sum by the change in its count. At 64 clients (G1):

| Stage | Mean per request |
|---|---:|
| Request on the node, from decoding to response queued (`dsoc_client_request_seconds{op="write"}`) | 43.38 ms |
| of which waiting for Ratis to commit and apply (`dsoc_raft_request_seconds{kind="command"}`) | 43.35 ms |
| of which applying to the state machine (`dsoc_statemachine_apply_seconds`) | 0.004 ms |

So our own code (the NIO event loop, framing, protobuf decoding, session handling, apply) costs well under 0.1 ms per request: essentially all latency is inside Ratis. Ratis's own metrics attribute it further:

- **Log flush.** A Raft log `fsync` took 4.1 ms at the median and 8.9 ms at p99 (`syncTime`, from [`metrics-g1.txt`](performance/metrics-g1.txt)); at 1 client it was 3.5 ms. A write needs a flush on the leader and on at least one follower before it commits, and each server has one log worker that flushes serially. That makes a single client's write about 10 ms, and caps each server at about 1 / 4.4 ms ≈ 230 flushes per second. The 64-client throughput is only reachable because Ratis batches several entries into one flush; at 1,500 ops/s that means roughly 6 entries per flush, inferred from those two numbers rather than measured directly.
- **Queueing.** In a closed loop, latency ≈ clients / throughput (Little's law): 64 / 1,498 ops/s = 42.7 ms, matching the measured 43 ms mean. Above a few clients, extra clients mostly add queueing.
- **Not yet explained:** the step from 10 ms at 1 client to 28 ms at 4 clients, which is larger than flush batching alone predicts.

macOS `fsync` does not flush the drive's write cache (`F_FULLFSYNC` does), so these flush times are lower bounds for durable writes on real disks. On GCE Persistent Disk the flush cost will differ; the stage breakdown is the tool to measure it there.

### Reads

Linearizable reads go through Ratis's ReadIndex:

| Workload | Clients | ops/s | p50 | p99 | p99.9 |
|---|---:|---:|---:|---:|---:|
| Reads only | 1 | 16,802 | 0.051 ms | 0.145 ms | 0.529 ms |
| Reads only | 16 | 30,056 | 0.44 ms | 1.45 ms | 4.6 ms |
| Reads after writes, mixed workload | 1 | 3 | 510 ms | 526 ms | 526 ms |

Two findings, both from Ratis's ReadIndex implementation in 3.3.1 (read in its bytecode, `LeaderStateImpl.getReadIndex` and `ReadIndexHeartbeats`):

1. **A read after a write waits about half a second.** The read needs a majority to acknowledge the leader's new commit index. Ratis asks the log appenders for a heartbeat, but in practice the read completes with the next periodic heartbeat, which is sent every half of the minimum election timeout (1 s by default, so 500 ms). Under load, appends flow constantly and reads complete within the normal write latency. Upstream [RATIS-2392](https://mail-archive.com/issues@ratis.apache.org/msg14473.html) proposes sending a heartbeat immediately after a ReadIndex request.
2. **When the commit index has not moved since the last acknowledged heartbeat, the leader answers without contacting anyone,** which is why read-only workloads take 50 µs. This is also a **correctness limitation**: a leader that has been deposed, but has not yet stepped down, keeps a frozen commit index and can answer reads with values a new leader has since overwritten. It steps down only after hearing from no majority for the maximum election timeout, or longer if its process is paused. Reads are then linearizable only under a timing assumption, like a leader lease, not unconditionally. Writes, leases and fencing tokens are not affected. Recorded as a known limitation in [consensus.md](consensus.md#commands-and-queries); it is not yet reproduced by a failure test.

Neither is fixed by configuration: disabling `raft.server.read.leader.heartbeat-check` removes the leadership check altogether, and Ratis's leader lease is clock-dependent (it would need documented bounds on clock drift, [lease-design.md](lease-design.md#assumptions)). Both stay off.

### Garbage collection: G1 and ZGC

Stop-the-world time from `-Xlog:safepoint` (every safepoint, including GC pauses), over the whole 1/4/16/64-client run, for each of the three nodes:

| Collector | ops/s at 64 clients | Write p99 / p99.9 at 64 | Pauses per node | Mean pause | Max pause |
|---|---:|---:|---:|---:|---:|
| G1 (default) | 1,498 | 67.8 / 135 ms | 40–76 | 4.0–5.0 ms | 10.6–14.4 ms |
| ZGC (generational) | 1,511 | 74.9 / 160 ms | 12–18 | 0.08–0.12 ms | 0.6–0.8 ms |

ZGC cuts pause times by more than 10×, but the request tails are no better: at p99.9 a request takes 130 to 160 ms with either collector, far longer than any pause. On this machine the tails come from somewhere else, most likely flush outliers and CPU contention. A first ZGC run reached only 1,195 ops/s, with one 570 ms stall at p99.9 and no allocation stalls in its GC log. It did not repeat, and is counted as noise. **Decision:** keep the JVM default (G1) for now. Revisit on the GCE machines, where CPU is not shared with a desktop, and where the pause budget matters relative to election timeouts (1–2 s): even G1's worst pause here is under 1.5 % of the minimum election timeout.

### Profiling (JDK Flight Recorder)

```sh
NODE_OPTS="-XX:StartFlightRecording=filename=/tmp/node-%p.jfr,settings=profile" scripts/bench-local.sh g1-jfr 64
jfr view hot-methods /tmp/node-<pid>.jfr
jfr view cpu-load /tmp/node-<pid>.jfr
jfr view allocation-by-class /tmp/node-<pid>.jfr
```

With the leader at 64 clients:

- **CPU:** the leader's JVM averaged 3.3 % user and 1.2 % system CPU, while the machine as a whole averaged 77 %. The node is not CPU-bound. The execution profile is flat, with no method above 2 % of samples, spread over Ratis's gRPC/Netty transport, protobuf, Ratis's log and our NIO buffers.
- **Allocation:** `byte[]` leads with 17 % of sampled allocation pressure. By site, the top entries are byte-array copies (8 %), then reflection, class-file parsing and jar inflation. Those come from class loading and JIT warm-up: the recording covers start-up as well as the run. Next are boxing (`Long.valueOf`), Ratis protobuf builders and Ratis locks. The only site of ours above 1 % is `ByteQueue.ensureWritable` (1.0 %), where the NIO write buffer grows.
- **Caveat:** the `profile` settings perturbed this run heavily, with safepoints of up to 1.9 s and throughput down to 356 ops/s. Use such runs for *where* time goes, never for latency. The recordings are not kept in the repository; the commands above reproduce them.

### One Ratis setting: appender wait time

Ratis's log appender waits up to `raft.server.log.appender.wait-time.min` (default 10 ms) to batch entries before sending. Nodes accept Ratis properties as JVM system properties, `-Ddsoc.ratis.<key>=<value>`, applied before the startup safety check, so they cannot weaken the settings it pins. Interleaved A/B runs at 64 clients, 15 s each ([`wait-time-ab.tsv`](performance/wait-time-ab.tsv)):

| Pair | 10 ms (default): ops/s, write p50 | 0 ms: ops/s, write p50 |
|---|---|---|
| 1 | 3,033, 21.0 ms | 1,569, 44.4 ms |
| 2 | 1,437, 24.6 ms | 379, 154 ms |
| 3 | 1,976, 26.2 ms | 348, 146 ms |

```sh
for v in 10ms 0ms; do NODE_OPTS=-Ddsoc.ratis.raft.server.log.appender.wait-time.min=$v DURATION=15 OUT=ab.tsv scripts/bench-local.sh wait-$v 64; done
```

0 ms is worse in every pair, by 2 to 5× in throughput: without the wait, appenders send smaller batches more often, so there are more round trips and more flushes per entry. **The default stays.** The spread between pairs also shows how noisy this machine is.

## GCE cluster

Three nodes on Compute Engine, created with Terraform ([deployment.md](deployment.md)) on 2026-12-03 and deleted the same evening:

- **Zone:** us-central1-a, Ubuntu 24.04, JDK 25 in Docker (`eclipse-temurin:25-jre`), G1 with `-XX:MaxRAMPercentage=50`.
- **Disks:** a 10 GB `pd-balanced` disk per node for `data_dir`.
- **Load:** `dsoc-load` ran on a separate e2-standard-2 VM in the same zone, with the workload described in [Cluster latency](#cluster-latency) but a 10 s warm-up and a 30 s measurement.
- **Nodes:** first e2-small (2 shared vCPUs billed as 0.5, 2 GB), then the same disks and data on e2-standard-2 (2 vCPUs, 8 GB). Resizing restarted all three nodes, which recovered from their disks and elected a new leader on their own.

Commands: `deployment/gcp/bench-gce.sh <label> 1 4 16 64` and `deployment/gcp/drill-leader-kill.sh 10`. Raw results:

- `gce-<type>.tsv` and `.txt`, and their `-readonly` variants;
- per-node metrics, CPU, TCP retransmits and pause statistics in `metrics-gce-e2std2-*.txt` and `nodes-gce-e2small-*.txt`;
- the drill in `drill-leader-kill.tsv`.

### Throughput and latency

| Nodes | Clients | ops/s | Write p50 | p99 | p99.9 |
|---|---:|---:|---:|---:|---:|
| e2-small | 1 | 21 | 6.2 ms | 10.8 ms | 16.6 ms |
| | 4 | 1,017 | 3.5 | 8.7 | 30.9 |
| | 16 | 2,950 | 3.7 | 28.4 | 188 |
| | 64 | 1,573 | 9.3 | 221 | 254 |
| e2-standard-2 | 1 | 16 | 6.8 | 13.9 | 17.7 |
| | 4 | 878 | 4.3 | 8.3 | 29.6 |
| | 16 | 2,875 | 5.1 | 11.4 | 58.1 |
| | 64 | **5,738** | 10.7 | **25.5** | 118 |

Linearizable reads only:

| Nodes | Clients | ops/s | p50 | p99 | p99.9 |
|---|---:|---:|---:|---:|---:|
| e2-small | 1 | 2,526 | 0.32 ms | 0.57 ms | 1.4 ms |
| | 16 | 4,111 | 0.92 | 189 | 190 |
| e2-standard-2 | 1 | 2,257 | 0.41 | 0.63 | 1.1 |
| | 16 | **17,969** | 0.86 | **1.3** | 5.1 |

At one client, throughput is low for the reason found on the laptop: a read that follows a write waits for the next heartbeat (about 500 ms, [Reads](#reads)).

### What differs from the laptop

- **Flushes are fast on Persistent Disk.** The Raft log's `fsync` took 0.64 to 1.03 ms at the median and 1.2 to 2.5 ms at p99, on all three nodes and both machine types, (Ratis `syncTime`), against about 4 ms on the laptop. Writes at a few clients take 3.5 to 4.3 ms end to end, so commits are no longer flush-bound at low load.
- **Our code is still a small part.** At 64 clients on e2-standard-2, a write spent 9.3 ms on the node, of which 8.6 ms was waiting for Ratis and 0.008 ms was applying.
- **e2-small runs out of CPU, and GC pauses become the tail.** On e2-small the leader's stop-the-world pauses reached 239 ms at p99 (243 ms max). They were G1 young and remark pauses on a heap of about 200 MB, which normally take a few milliseconds; the followers peaked at 67 to 72 ms. Their GC threads did not get CPU: e2-small sustains half a vCPU. That matches the cliff at 64 clients (p95 200 ms, throughput falling to 1,573 ops/s) and the 189 ms read p99 at 16 clients. The network is ruled out: TCP retransmitted 0.02 % of the leader's segments.
- **On e2-standard-2** throughput at 64 clients is 3.6× higher and write p99 is 25.5 ms instead of 221 ms. GC pauses are still long for such a small heap (mean 31 to 35 ms, max 111 to 172 ms), so JVM sizing remains open.

### Leader crash drill

On e2-standard-2: 10 times, the leader's process was killed with SIGKILL while 8 clients wrote continuously. systemd restarted the killed node, and it caught up before the next kill. The client-observed gap is the longest single request of the run: requests in flight at the crash waited for a new election (timeout 1 to 2 s) and the client's retry.

| | Result |
|---|---|
| Elections | 10 (term 2 → 12), one per kill |
| Requests failed | 0 in all 10 runs |
| Longest client stall, 9 valid kills | min 2.31 s, median 2.77 s, mean 2.95 s, max 3.75 s |
| Write p99 over each 30 s run, including the crash (9 valid kills) | 15.7 to 24.1 ms |

Kill 5's longest request was 78 ms, although an election did happen. The kill most likely landed outside the measured window, which the script cannot confirm, so kill 5 is excluded rather than counted as a fast recovery. Shorter election timeouts would shorten the gap, at the cost of needless elections during GC pauses like those on e2-small. They stay at 1 to 2 s until JVM sizing is settled.

## Shard movement on membership changes

`PlacementMovement` (`benchmarks` module) counts how many shards change owner when a member joins: rendezvous hashing (the system's placement, ADR-0011) against `hash(shard) mod n`. It uses 1,024 shards in each of 20 maps and is deterministic. Output: [`placement-movement.txt`](performance/placement-movement.txt).

```sh
./gradlew :benchmarks:compileJava
java -cp benchmarks/build/classes/java/main:sharding/build/classes/java/main dsoc.benchmarks.PlacementMovement 1024 20
```

| Join | Rendezvous | Modulo | Minimum possible, 1/(n+1) |
|---|---:|---:|---:|
| 2 → 3 | 33.1 % | 66.9 % | 33.3 % |
| 3 → 4 | 24.6 % | 75.4 % | 25.0 % |
| 4 → 5 | 20.0 % | 79.9 % | 20.0 % |
| 8 → 9 | 11.3 % | 88.8 % | 11.1 % |

## Bottlenecks and next steps

1. **Raft log flushes** set both the write latency (about 10 ms with one client: a leader flush and a follower flush) and the throughput ceiling (one flush at a time per server, about 4 ms each, so throughput grows only with batching). Next, on GCE: measure flush time on Persistent Disk, and then evaluate `raft.server.log.force.sync.num` and the write buffer size, with before/after numbers. Settings that acknowledge writes before they are durable stay off.
2. **ReadIndex** costs about 500 ms for a read that follows a write on an idle cluster, and has the stale-read short-cut described above. The fix (for example, confirming leadership with a fresh heartbeat round for every read batch) needs a design, a failure test, and its own measurement.
3. **Tail latency** (p99.9 of 130 to 160 ms at 64 clients) is not explained by GC on either collector. Next: correlate request tails with Ratis flush outliers on quiet machines.
4. **Not bottlenecks** (measured): our networking layer and request handling (under 0.1 ms of a 43 ms request), state-machine apply (4 µs to 0.1 ms), and frame encoding and decoding. Optimizing NIO buffers, or replacing Ratis's transport with ours, is not justified by these measurements.

### Caveats

- **Coordinated omission.** Closed-loop latencies are latencies at a given concurrency. Under overload they understate what clients arriving at a fixed rate would see ([ADR-0013](decisions/0013-metrics-and-benchmarks.md)).
- **One machine, shared with a desktop.** No network latency between nodes, `fsync` without `F_FULLFSYNC`, and CPU shared with the other nodes, the load generator and background processes.
- **One run per configuration** in the tables, apart from the A/B comparison. Ratis's timer quantiles (`syncTime` and so on) cover a recent sliding window, not exactly the measured interval.
