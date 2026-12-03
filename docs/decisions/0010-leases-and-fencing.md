# ADR-0010: Leases decided by the leader's monotonic clock, with fencing tokens

- **Status:** Accepted
- **Date:** 2026-12-03

## Context

The coordination service's main job is time-limited ownership: a resource has at most one owner, the owner keeps it by renewing, and a resource whose owner went silent becomes available again (AGENTS.md §4.4). Every replica must agree on who owns what, so the state lives in the replicated state machine. But that state machine must be deterministic (ADR-0007): it cannot read a clock, and "this lease has expired" is a statement about time.

Two further facts shape the design:

- Clocks on different machines disagree, and wall clocks jump (NTP steps, manual changes). Only a machine's *monotonic* clock measures elapsed time reliably, and only on that machine.
- A process can stop for an arbitrary time (a long garbage collection, a stopped VM) between checking that it holds a lease and acting on it. No lease protocol alone can stop such a process from acting late (AGENTS.md §4.5, Kleppmann's fencing argument).

## Problem

1. Who decides that a lease has expired, and how does that decision enter the deterministic log?
2. What happens to running leases when the leader changes?
3. How long may a client act as owner?
4. How is a holder that paused past its lease stopped from doing damage?

## Considered alternatives

- **Replicas expire leases from wall-clock timestamps in commands** (like session expiry, ADR-0009). Deterministic, but a leader whose wall clock runs fast stamps a time far ahead and expires every lease at once: a *safety* failure for leases, where for sessions it was only liveness.
- **Ratis leader leases** (`raft.server.leader.lease.enabled`) for local reads. Unrelated to resource leases, and clock-dependent; still disabled (ADR-0005).
- **Expiry by the client's own release only.** A crashed client would hold its lease forever.
- **The leader decides expiry with its monotonic clock and commits the decision.** Chosen; it is the approach of Chubby-style lock services adapted to Raft.

## Decision

### Replicated state

- `AcquireLease(resource, owner, duration)` grants a free resource. The **fencing token is the log index of the grant** (ROADMAP D4), so every later grant, on any resource, has a higher token, across leader changes and restarts.
- `RenewLease(resource, token)` updates the lease's `renewed_at` (the renewal's log index); `ReleaseLease(resource, token)` ends it. Both require the current token.
- `ExpireLease(resource, token, renewed_at)` ends the lease **only if it still has that token and was last renewed at `renewed_at`**. The state never expires a lease on its own.
- `GetOwner(resource)` is a linearizable read.
- Lease commands are normal session commands (ADR-0009): a retried acquire returns the original grant.

### The leader's timers (`LeaseKeeper`)

- Only the leader times leases, with `System.nanoTime()`. After applying a grant or renewal it starts (or restarts) that lease's timer at the full duration. When a timer runs out it submits `ExpireLease` with the token and the renewal it was timed from. If a renewal committed in the meantime, the command has no effect, and the renewal has restarted the timer.
- **A new leader waits out every lease.** It cannot know how recently its predecessor saw a renewal, so when it becomes ready (`notifyLeaderReady`) it starts every lease's timer from that moment, at full duration.
- A deposed leader's expiry commands cannot commit. A leader that pauses only expires later.

### What clients are told

The acquire or renew response carries `valid_for_ms = duration − margin`, with `margin = duration / 50 + 100 ms`. The client may act as owner until **the send time of its request plus `valid_for_ms`**, on its own monotonic clock. If the request was retried, it counts from the first attempt.

### Fencing

Every lease carries its token, and the client API returns it. Downstream resources must reject requests whose token is lower than the highest they have seen; `FencingGuard` in the client library implements that check atomically.

### Watching

`WatchOwnership(resource)` streams the owner as one node applies changes, with the log index each event reflects. It is for reacting to changes (for example, trying to acquire a released resource), not for proving ownership, and is not linearizable.

## Why this is safe

Let a holder send an acquire or renew at time `s` (its clock), and let the leader that applied it start a timer at `a` (the leader's clock). `a` happens after `s`, because the request must arrive and commit first. The holder stops at `s + duration − margin`; the leader expires at `a + duration` at the earliest, or later if leadership changed, since a new leader starts from its own take-over, which is later still. With clock rates within the drift bound, `s + duration − margin` comes before `a + duration`, so the old holder's window closes before anyone else can be granted the lease.

If the holder pauses past its window anyway, its next request to the downstream resource carries a token lower than the new holder's, and is rejected once the new holder has used the resource. Fencing, not timing, is what protects the resource.

## Assumptions

- **Clock rates:** the monotonic clocks of clients and leaders advance at rates within **1 %** of each other. The margin is twice that (2 %) plus 100 ms for scheduling delay. No assumption is made about wall-clock agreement or synchronization; wall clocks are not used for leases at all.
- **Process pauses** are unbounded. They cannot make the leader expire a lease early, only late; and a paused holder is stopped by fencing.
- **Downstream resources** must check tokens. A resource that does not is protected only by timing, which pauses defeat.

## Tradeoffs

- **Leader changes extend leases.** After a failover every lease lives up to one extra duration before it can expire. Short durations limit this; durations are 1 s to 10 min.
- **Expiry is late, never early.** A lease ends at least one duration after its last renewal, plus commit time, plus the keeper's scheduling delay. `GetOwner` reports a lease as held until its expiry commits.
- **Expiry writes a log entry** per expired lease.
- **The margin trades usable lease time for safety.** A 10-second lease is usable for 9.7 seconds.
- **Owners are labels.** The owner string is not authenticated; any client can claim any name (no authentication yet, ADR-0006).

## Consequences

- Unit tests cover the lease rules, including stale expiries, and the randomized replay test models leases.
- In-process cluster tests check that unrenewed leases expire no earlier than their duration, that renewed leases stay held, that only the leader times leases, and that a new leader waits a full duration after taking over before expiring anything.
- Failure tests (M5 harness) run lease holders that pause past their leases against a fenced resource during partitions and pauses, and check that no two holders' validity windows overlap and that the resource never accepts a stale token after a newer one.
- See [docs/lease-design.md](../lease-design.md).
