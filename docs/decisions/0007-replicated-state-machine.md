# ADR-0007: Replicated state machine: commands, determinism and snapshots

- **Status:** Accepted
- **Date:** 2026-12-03

## Context

With consensus provided by Apache Ratis ([ADR-0005](0005-consensus-apache-ratis.md)), the system's own correctness rests on the state machine Ratis drives. Every replica must reach the same state from the same log. Snapshots must reproduce that state exactly. And nothing written to disk may be lost or misread after a crash, including a crash in the middle of writing a snapshot.

Two formats are fixed by these decisions: the log-entry payload and the snapshot file. Both are stored durably and read back by future versions of the code, so they are expensive to change later.

## Problem

1. How are commands, results and state encoded?
2. How is determinism guaranteed and tested?
3. How are snapshots written, found and loaded safely?
4. What do the first commands do, before leases exist?

## Considered alternatives

- **State machine logic inside the Ratis subclass.** Fewer classes, but determinism could then only be tested through Ratis, with real threads and timing.
- **Ratis's `MD5FileUtil` / `AtomicFileOutputStream` for snapshot files.** Less code, but they do not `fsync`. A lost `.md5` marker after a crash makes Ratis fall back to an older snapshot whose following log entries may already be purged.
- **Rejecting bad commands by failing the apply future.** Ratis logs every failed apply as an error on every replica, and a failure is not a well-defined result type.
- **Starting with lease commands.** Lease semantics (time, expiry, fencing) need their own design (ADR-0010); doing them now would mix two pieces of work.

## Decision

### Encoding

- Commands, results, queries and snapshots are Protocol Buffers messages in the `protocol` module (`dsoc/statemachine/v1/state_machine.proto`).
- A `Command` is a `oneof` envelope. Unset or unknown kinds are rejected as `MALFORMED`, never treated as no-ops.
- Schema evolution follows protobuf's rules strictly. Fields are never renumbered, reused or retyped. Removed fields become `reserved`.

### Determinism

- `CoordinationState` (in `dsoc.consensus.state`) is a pure class with no clocks, randomness, I/O, threads or Ratis types. `apply(index, command)` depends only on the previous state and its arguments.
- Time-dependent commands (leases) will carry leader-stamped time inside the command; replicas never read their own clocks.
- **Rejections are results.** Malformed commands, invalid arguments and failed compare-and-set preconditions return a `Rejection` inside a successful `CommandResult`. Rejected commands still consume their log index. The only exception is a non-increasing index, which means the caller is replaying the log wrongly.
- `CoordinationStateMachine` adapts the state to Ratis. A read/write lock lets queries on Ratis threads see a consistent state, and the applied index is updated under the same lock as the state.

### First commands: registers

- `RegisterWrite(key, value)`, `RegisterCompareAndSet(key, expected_revision, value)`, and the queries `RegisterRead(key)` and `StateDigest`.
- A register's revision is the log index of its last write, so revisions are strictly increasing across all registers, leaders and restarts. This is the property fencing tokens use (ADR-0010).
- Registers give the failure-testing harness linearizable operations to check. Lease commands join the same envelope later (ADR-0010).
- Limits: keys are 1–256 bytes of UTF-8; values are at most 64 KiB.

### Snapshots

- **Canonical encoding.** Registers are sorted by key, so equal states produce byte-identical snapshots. The `StateDigest` query is a SHA-256 of that encoding, for comparing replicas.
- **File layout:** an 8-byte magic `DSOCSNAP`, a format version, the term and index of the last included entry, the payload length, the protobuf payload, then a CRC32C trailer. On load, the term and index in the header must match the file name.
- **Ratis's conventions.** Files are named `snapshot.<term>_<index>` in Ratis's state-machine directory. A companion `.md5` file marks a snapshot complete: Ratis picks the newest snapshot that has one and sends it to lagging followers.
- **Write order:**
  1. Write `<name>.tmp`, then `fsync` it.
  2. Atomically rename it to `<name>`, then `fsync` the directory.
  3. Write `<name>.md5.tmp`, `fsync`, rename to `<name>.md5`, `fsync` the directory.

  Only then is the snapshot reported to Ratis, which may purge the log it covers. A crash at any step leaves the previous snapshot as the newest complete one.
- **Cleanup and triggering.** Leftover `*.tmp` files are deleted at startup. Snapshots are taken automatically every `snapshot_threshold` applied entries (default 10,000), and the newest 2 are kept.
- **Lifecycle.** The state machine tracks Ratis's lifecycle (`RUNNING` → `PAUSED` during a snapshot install → `RUNNING`). Ratis requires this before it will load an installed snapshot.

## Tradeoffs

- **Rolling upgrades.** A command kind added in a newer version is `MALFORMED` to older replicas, so replicas running different versions would diverge. New command kinds must be gated behind a committed cluster-version command before mixed-version clusters are supported. That is not built yet.
- **Snapshot cost.** A snapshot serializes the whole state in memory and blocks applies while it is captured (under the read lock, on Ratis's apply thread). This is fine for the expected state sizes; large states would need incremental or streaming snapshots.
- **Digest cost.** A `StateDigest` query is O(state size). It is a diagnostic, not a hot-path query.
- **Lock overhead.** The read/write lock costs every apply and query, and has not been measured. The single-writer alternative is an immutable state published to readers.
- **Durability of installed snapshots.** Ratis's follower-side installation writes and renames files without the `fsync` discipline above. This has not been verified.

## Consequences

- Determinism is unit-tested directly. Hundreds of seeded random command logs are checked against an independent model, for identical results and bytes across replays, and for equivalence of snapshot plus remaining log with a full replay.
- A crash at every step of a snapshot write is simulated and checked against Ratis's own snapshot selection.
- Multi-process tests SIGKILL random nodes during writes, with frequent snapshots. Afterwards every replica must have an identical digest and every acknowledged write must be readable.
- The `node` and test code use `CoordinationMessages` to build commands until the client API exists (ADR-0009).
