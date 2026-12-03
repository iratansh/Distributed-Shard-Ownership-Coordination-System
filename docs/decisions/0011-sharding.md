# ADR-0011: Shard maps: rendezvous placement, lease-based membership, committed handoffs

- **Status:** Accepted
- **Date:** 2026-12-03

## Context

AGENTS.md §4.6 asks the cluster to assign logical shards to available workers: a configurable shard count, deterministic placement, membership awareness, minimal unnecessary movement, controlled rebalancing with explicit ownership transitions, and recovery after failures. Membership changes must not trigger unrestricted redistribution, and failure suspicion must not directly change safety-critical state (ROADMAP D5).

The owners are **application workers** that use the cluster, not the cluster's own nodes (decided with the project owner, 2026-12-03). Leases (ADR-0010) and sessions (ADR-0009) already exist.

## Problem

1. Which placement function?
2. What is a member, and how does the cluster decide that one has failed?
3. How does a shard move from one worker to another without two workers using it at once?
4. How is rebalancing controlled?

## Considered alternatives

**Placement**

| | Consistent hashing (ring + virtual nodes) | Rendezvous (highest random weight) |
|---|---|---|
| Movement when a member leaves | its arcs, to ring successors | exactly its shards, each to its runner-up |
| Movement when a member joins | about 1/n, from neighbours | about 1/n, from everyone |
| Balance | needs many virtual nodes per member | good with none |
| State | a sorted ring | none: a function of the member set |
| Cost per lookup | O(log(n·v)) | O(n) |

Both achieve near-minimal movement. Rendezvous needs no ring, no virtual-node tuning and no shared structure: the replicated state and every client compute the same owner from the member list. Its O(n) lookup cost is irrelevant at our sizes (up to 4096 shards and 1000 members, computed only on membership changes). **Chosen: rendezvous hashing.**

**Membership and failure detection**

- **Ratis follower liveness.** Describes cluster nodes, not workers.
- **Sessions (ADR-0009).** Expire by node-stamped wall-clock time, which is fine for exactly-once but would make shard safety depend on clock agreement.
- **A membership lease per worker**, expired only by the leader's monotonic timer (ADR-0010). **Chosen**: the same safety argument as resource leases.

**Moving a shard**

- **Reassign immediately.** The old owner may still be working; two owners at once.
- **Reassign after the old owner's membership expires.** Safe, but a live worker would never give up a shard during rebalancing.
- **Explicit handoff:** the old owner is told, stops, and acknowledges; if it does not, the leader times the handoff out. **Chosen.**

## Decision

### State (`CoordinationState`, `ShardMaps`)

- A **shard map** has a name, a shard count (1–4096) and `max_concurrent_moves`. Resources map to shards by `shardOf(resource) = hash(resource) mod shard_count` (`ShardHash`, a fixed FNV-1a + SplitMix64 hash, pinned by tests against an independent implementation).
- A **member** joins with a membership lease (token = log index of the join), renews it as a heartbeat, and leaves, or is expired by the leader's `ExpireMember`.
- Each **shard** is `UNASSIGNED` (no members), `OWNED(owner, token)`, or `HANDING_OFF(owner, token, target)`. The token is the log index of the grant: a fencing token that increases with every new owner.

### Rebalancing (deterministic, inside the state)

After any membership change or completed handoff, each shard's target is its rendezvous owner among the current members:

- **Unassigned, or the owner is no longer a member** (left, or expired): granted to the target at once. A member that left has stopped; one that expired must have stopped (below).
- **Owned by a live member that is not the target:** a handoff starts, `OWNED → HANDING_OFF`, if fewer than `max_concurrent_moves` handoffs are in progress. Otherwise it waits for a later rebalance.
- **A handoff completes** (`HANDING_OFF → RELEASED → OWNED(target)`, with a new token) when the old owner acknowledges, or when the leader's timer runs out after the old owner's membership duration (`ExpireHandoff`). A handoff whose owner becomes the target again is cancelled, and the owner keeps its token.

Shards whose owner did not change keep their owner and token: movement is exactly what rendezvous hashing requires.

### When a worker may use a shard

A worker uses shard *s* only while its **latest membership renewal** listed *s* as `OWNED` by it, and that renewal's validity has not run out: send time + `duration − margin`, as for leases. When a renewal shows `HANDING_OFF`, it stops using the shard and acknowledges.

Why no two workers use a shard at once:

- **The old owner expired.** The leader expires its membership no earlier than `duration` after applying its last renewal; its validity ended before that (ADR-0010). Only then is the shard granted to someone else.
- **The old owner acknowledged.** It stopped before sending the acknowledgement.
- **The old owner did not acknowledge.** Its last renewal showing `OWNED` was sent before the handoff started; the leader's handoff timer starts after the handoff is applied and runs for the owner's full duration, so the owner's validity ended first.
- **The new owner** learns of its grant from a renewal sent after the grant was committed.

And as with leases, a worker that pauses past its validity is stopped by fencing: the shard's token increases with every new owner.

### Timers

The leader's `LeaseKeeper` times memberships and handoffs alongside leases, and restarts all timers at full duration when a leader takes over.

### Ratis membership information

`ConsensusServer.status()`, and the client API's `GetClusterStatus`, report each member's role, term, leader and per-peer last-contact times. This is suspicion for operators; it changes nothing in the replicated state.

## Tradeoffs

- **Rate limiting is by concurrency, not time.** `max_concurrent_moves` bounds handoffs in progress; a cooperative fleet moves as fast as it acknowledges.
- **Unowned time.** A shard has no usable owner between the old owner's last validity and the new owner's next renewal: for a crash, up to about one membership duration plus one renewal interval. Workers renew at a third of their duration.
- **Placement ignores load and capacity.** Every member gets an equal share; weighted rendezvous is a possible extension.
- **O(shards × members) work per membership change**, on every replica.
- **Renewals carry the member's assignments**, which grows with its share of shards.

## Consequences

- Placement properties (spread, minimal movement on leave and join, independence from member order) are unit-tested; the hash is pinned.
- A randomized test checks the rebalancer's invariants after every command, and that the map converges to rendezvous placement once handoffs complete.
- Process-level tests measure shard movement and unowned time after a worker crash, and check that no two workers' ownership windows for a shard overlap.
- See [docs/sharding.md](../sharding.md).
