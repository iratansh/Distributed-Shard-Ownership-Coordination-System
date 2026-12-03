# ADR-0012: Membership changes through Ratis, and log retention

- **Status:** Accepted
- **Date:** 2026-12-03

## Context

Until M9 the Raft group was fixed when nodes were formatted (ADR-0005). Long-running clusters need to replace failed machines and grow, and their Raft logs must not grow without bound. Two Ratis defaults matter here:

- Ratis keeps the log until a snapshot covers it, but by default only up to what every follower already has. One follower that is down pins the log forever.
- Its default segment size is 32 MiB, and the log is deleted in whole segments, so a lightly loaded cluster rarely deletes anything.

## Problem

1. How are members added and removed safely, and by whom?
2. Where does the current membership live, given that nodes' configuration files are static?
3. What does a removed node do?
4. How large may the log grow?

## Considered alternatives

- **Edit every node's configuration and restart them.** Simple, but two nodes with different member lists can each believe a different majority is enough: the classic membership-change split brain.
- **Single-server changes** (Raft dissertation §4.1). Safe one at a time, but Ratis implements joint consensus, which is equally safe and handles any change.
- **Unconditional `setConfiguration`.** Computed from a stale view, it can silently drop a member another operator just added.
- **Ratis's default purge policy.** Keeps every entry a down follower would need: unbounded log during long outages.

## Decision

- **Joint consensus through Ratis**, driven by `MembershipAdmin` (`consensus` module) and the `dsoc-admin` tool. Every change is **compare-and-set** against the configuration read from the leader, and retried if it changed meanwhile.
- **Ratis stores the current configuration** (in its storage metadata, independent of the log), so it survives log purging and restarts; a node's configuration file is used only to format its storage and to find the cluster.
- **Joining nodes** are formatted with a configuration listing the new member set and started before they are added; pre-vote (Ratis's default) keeps them from raising terms while they wait. The leader catches them up before the configuration switches.
- **A removed node exits with status 78** after Ratis shuts down its member, distinct from 70 (restart me), so a supervisor can be told not to restart it.
- **Log retention:** a configurable segment size (`log_segment_kib`, default 8 MiB); purge up to the snapshot even when a follower lags (it then installs a snapshot); preserve `snapshot_threshold` entries behind the snapshot for briefly lagging followers; purge at most every `min(snapshot_threshold, 1024)` entries.

## Tradeoffs

- **Snapshot installs instead of log catch-up** for followers that fall more than a threshold behind: more data to send at once, but a bounded log.
- **Smaller segments** mean more files and more frequent segment rolls.
- **Configuration files drift** from the real membership after changes; operators should update them (they matter when a node is reformatted, and to clients).
- **The admin tool needs a reachable member** in the configuration it is given.

## Consequences

- In-process tests add a member under load (it installs a snapshot because the leader purged its log), remove the leader, and restart every node after a change (the persisted configuration wins over files listing the old members).
- A process-level test is the M9 exit criterion: a fourth node joins under load and catches up via a snapshot.
- See [docs/operations.md](../operations.md).
