# ADR-0003: Raft core as a deterministic state machine without I/O

- **Status:** Superseded by [ADR-0005](0005-consensus-apache-ratis.md)
- **Date:** 2026-11-28

> **Superseded (2026-12-02):** the project uses Apache Ratis instead of a custom Raft implementation (ADR-0005). Ratis owns its threads, timers and I/O, so the pure state-machine structure and deterministic simulator below are no longer planned. The principle survives in a narrower form: our *coordination* state machine is deterministic (no clock reads or randomness in `applyTransaction`) and is unit-tested as a pure function of the log. The text below is kept as the historical record.

## Context

The consensus engine has to follow Raft's safety rules exactly (AGENTS.md §4.2). The worst Raft bugs depend on timing: a message delayed past an election, a crash between persisting and replying, a partition healing at the wrong moment. Real multi-process tests reach these interleavings only by luck, and when they fail they usually can't be reproduced.

## Problem

How should the Raft implementation be structured so its safety properties can be tested thoroughly and reproducibly?

## Considered alternatives

1. **Raft owns its I/O and threads.** It has internal timers, reads and writes sockets directly, and calls fsync inline. This matches the paper's description most directly, but it can only be tested with real time and real networks. Failures are hard to reproduce, and timing and I/O get mixed into the protocol logic.
2. **Raft behind I/O interfaces (mock network and mock storage injected).** Easier to test than option 1, but threads and real timers remain, so test runs still aren't deterministic.
3. **Raft as a pure state machine driven from outside.** This is the approach etcd/raft uses.
4. **An existing Raft library.** Ruled out by the project's goal of building the algorithm itself.

## Decision

Option 3. The Raft core:

- Has **no threads, sockets, files or clock reads**.
- Accepts inputs:
  - `tick()`: one unit of logical time. The driver turns monotonic-clock time into ticks. Election and heartbeat timeouts are counted in ticks.
  - `step(message)`: a Raft message received from a peer.
  - `propose(command)`: a client command, accepted only on the leader.
- Produces a batch of outputs that the driver must carry out:
  1. Hard state (`currentTerm`, `votedFor`) and log entries to **persist**.
  2. Messages to **send**.
  3. Committed entries to **apply** to the state machine.
- Takes all randomness (election timeout jitter) from a seeded source passed in by the driver.

**Ordering contract:** the driver must make the persisted state durable before sending any message from the same batch. This is what makes "persist before responding" hold, since a vote or an AppendEntries acknowledgement only leaves the node after its state is on disk. The contract is written into the interface documentation and checked by tests in both the simulator and the real driver.

## Tradeoffs

- The driver carries real responsibility: persistence ordering, batching, and turning time into ticks. A bug there can break safety even when the core is correct, so the driver gets its own tests (ROADMAP M5/M6).
- It's more upfront structure than option 1.
- Logical ticks hide real-time effects such as garbage-collection pauses and clock jumps. Those are covered separately by real-process failure tests (ROADMAP M6) and by the lease design (ROADMAP M8).

## Consequences

- A deterministic simulator (ROADMAP M4) can run many cluster instances in one process, with virtual time, seeded message drops, delays, duplicates and reordering, partitions, and crashes at any point between batches. Any failing seed can be replayed exactly.
- Invariant checks (election safety, log matching, leader completeness, state machine safety) run after every simulation step.
- The same core runs unchanged in production. Only the driver differs.
- Batching (persisting many entries with one fsync, sending many messages per flush) falls out of the batch model naturally and can be tuned in the driver without touching protocol logic.

## References

- Ongaro & Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*, 2014.
- Ongaro, *Consensus: Bridging Theory and Practice* (PhD thesis), 2014.
- etcd/raft: an example of the "Ready" batch-output design.
