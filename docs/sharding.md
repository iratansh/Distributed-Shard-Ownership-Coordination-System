# Sharding

How the cluster assigns shards to application workers (ROADMAP M8). Decision record: [ADR-0011](decisions/0011-sharding.md). Timing and clock assumptions are the same as for leases: [lease-design.md](lease-design.md).

## Model

- A **shard map** (for example `orders`) splits a keyspace into `shard_count` shards (1–4096). A resource belongs to shard `ShardHash.shardOf(resource, shard_count)`, which every client computes the same way.
- **Workers** join a map as members, with a membership lease they renew as a heartbeat.
- The cluster assigns each shard to one member by **rendezvous hashing** over the current members, and moves shards only through committed transitions.

```
              grant (token = log index)
UNASSIGNED ─────────────────────────────► OWNED(owner)
                                            │  owner is no longer the target, and fewer than
                                            │  max_concurrent_moves handoffs are in progress
                                            ▼
                                       HANDING_OFF(owner → target)
                                            │  owner acknowledges, or the leader times out the
                                            │  handoff after the owner's membership duration
                                            ▼
                                  RELEASED → OWNED(target, new token)

If the owner leaves or its membership expires: OWNED or HANDING_OFF → OWNED(target, new token) at once.
```

## Operations

| Command | Who | Effect |
|---|---|---|
| `CreateShardMap(name, shard_count, max_concurrent_moves)` | operator | Creates the map; a repeat with the same settings is a no-op. `max_concurrent_moves` = 0 means `shard_count / 8`. |
| `JoinShardMap(map, member, duration)` | worker | Becomes a member (token = log index); rebalances. Returns the member's shards. |
| `RenewMembership(map, member, token)` | worker | Heartbeat. Returns the member's shards (`OWNED` or `HANDING_OFF`). |
| `AcknowledgeHandoff(map, shard, token)` | worker | "I stopped using this shard"; completes the handoff. |
| `LeaveShardMap(map, member, token)` | worker | Leaves; its shards move at once. |
| `ExpireMember`, `ExpireHandoff` | leader | From the leader's monotonic timers only. |
| `GetShardMap(map)` | anyone | Linearizable: members, every shard's state, owner and token, and the number of completed moves. |

## Using a shard safely

A worker uses shard *s* only while:

1. its latest renewal listed *s* as `OWNED` by it, and
2. that renewal is still valid: its send time + `duration − (2 % + 100 ms)`, on the worker's monotonic clock.

When a renewal lists *s* as `HANDING_OFF`, the worker stops using it, and then acknowledges. Every change the worker makes to the shard's data carries the shard's token, and the data store rejects lower tokens (`FencingGuard`), in case the worker paused past its validity.

The client library's `ShardWorker` does all of this: it joins, renews at a third of its duration, reports `shardAssigned` and `shardRevoked` to the application, acknowledges handoffs after the application has stopped, and exposes each owned shard's token and validity.

## Movement

Rendezvous hashing moves the theoretical minimum:

- **A member leaves or dies:** exactly its shards move, each to the member that scores next highest for it. No other shard changes owner or token.
- **A member joins:** it takes over exactly the shards it now scores highest for, about `1/n`, from everyone; no shard moves between two old members.

Handoffs to a joining member happen at most `max_concurrent_moves` at a time.

## Unowned time

A shard has no usable owner between the old owner's last validity and the new owner learning of its grant:

- **Crash:** at most about one membership duration (the leader's expiry timer, minus the part of the old owner's validity that was left) plus the new owner's renewal interval (a third of a duration) plus commit latency.
- **Handoff:** from the old owner's acknowledgement to the new owner's next renewal: at most a renewal interval.
- **Leader change:** the new leader restarts every membership and handoff timer, so expiry-driven moves can take up to one more duration.

The tests measure these intervals; see [failure-testing.md](failure-testing.md).

## Cluster status

`GetClusterStatus` returns, from the node asked: its role, term, leader, applied index, and how many milliseconds ago it last heard from each peer (each follower, on the leader; the leader, on a follower). It is for operators. Shard moves are driven only by committed membership, never by these numbers.
