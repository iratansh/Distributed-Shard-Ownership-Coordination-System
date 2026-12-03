# Leases and fencing

How ownership leases work, and the assumptions they rest on (ROADMAP M7). Decision record: [ADR-0010](decisions/0010-leases-and-fencing.md). Operations: [client-api.md](client-api.md).

## In one paragraph

A client acquires a lease on a resource and gets a **fencing token**, the log index of the grant, which is higher than every earlier grant's. It keeps the lease by renewing it, and may act as owner until the time it sent its last acquire or renew, plus a validity slightly shorter than the lease duration, measured on its own monotonic clock. The cluster never decides expiry from a timestamp: the leader runs a monotonic timer per lease, and when it runs out commits an `ExpireLease` command. A new leader restarts every timer at full duration. Every resource the owner changes must check the token, and refuse requests with a token lower than one it has already seen.

## Lifecycle

```
             AcquireLease (free)              RenewLease (token)
   free ─────────────────────────► held ◄────────────────────┐
     ▲                              │  └──────────────────────┘
     │   ReleaseLease (token)       │
     ├──────────────────────────────┤
     │   ExpireLease (token, renewed_at), from the leader's timer
     └──────────────────────────────┘
```

| Command | Effect | Result |
|---|---|---|
| `AcquireLease(resource, owner, duration)` | Grants if free. Token = log index. | The lease, or `LEASE_HELD` with the holder's token. |
| `RenewLease(resource, token)` | `renewed_at` = log index, if the token holds the lease. | The lease, or `LEASE_NOT_HELD`. |
| `ReleaseLease(resource, token)` | Ends the lease, if the token holds it. | `ended` true or false. |
| `ExpireLease(resource, token, renewed_at)` | Ends the lease, if it has that token and was last renewed at `renewed_at`. Leader only. | `ended` true or false. |
| `GetOwner(resource)` | — | Linearizable: the lease, or free. |

Durations are 1 s to 10 min. Resources and owner names are 1 to 256 bytes. At most 100,000 leases are held.

## Timing

```
holder clock:  s ──────────────────────────── s + duration − margin   (holder stops)
                \ request travels, commits, is applied
leader clock:    a ────────────────────────────── a + duration         (earliest expiry)
new leader:          t (takes over) ───────────────────── t + duration  (earliest expiry after failover)
```

- The holder measures from `s`, when it **sent** the acquire or renew (the first attempt, if retried).
- The leader measures from `a`, when it **applied** the command, which is after `s`. A new leader measures from `t`, when it became ready, which is after every commit of its predecessor.
- `margin = duration / 50 + 100 ms` (2 % plus 100 ms). For a 10 s lease the holder may act for 9.7 s; for a 1 s lease, 0.88 s.

## Assumptions (AGENTS.md §5.6)

| Topic | Assumption | If violated |
|---|---|---|
| Clock synchronization | None. Wall clocks are not used for leases. | — |
| Clock drift | Monotonic clocks of holders and leaders advance at rates within 1 % of each other. The margin covers 2 %. | A holder could still believe it holds a lease after the cluster expired it. Fencing still protects resources that check tokens. |
| Clock jumps | Monotonic clocks never jump (`System.nanoTime()`). Wall-clock steps do not affect leases. | — |
| Network latency | Unbounded. It only delays the start of the leader's timer, which delays expiry. | — |
| Process pauses (GC, stopped VM) | Unbounded. A paused leader expires late, never early. A paused holder may act after its lease ended. | The downstream resource rejects the stale token once it has seen the new holder's. |
| Leader failover | A new leader waits a full duration before expiring any lease. | — |
| Downstream resources | Check and record tokens atomically with the change they protect (`FencingGuard`). | Only timing protects them, and pauses defeat timing. |

## Fencing in practice

A holder sends its token with every change. The resource keeps the highest token seen per protected item and refuses lower ones:

```java
FencingGuard guard = new FencingGuard();           // in the downstream service
if (!guard.admit(resource, request.token())) {
    return reject("stale lease");                   // a newer holder has written
}
apply(request);                                     // must be atomic with admit, e.g. under one lock
```

Equal tokens are admitted: the same holder keeps writing under one lease. A resource that is reached only through a lease holder, and checks tokens this way, never accepts a change from an older holder after a newer holder's change, however long the old holder pauses.

## Watching

`WatchOwnership(resource)` sends the current owner and then every change one node applies, each with its log index. Events can lag behind the cluster, and intermediate owners can be skipped. The client library (`OwnershipWatcher`) reconnects to other nodes and drops events older than ones it has delivered. Use watches to react, not to prove ownership.

## Limitations

- After a leader change, leases can outlive their duration by up to one more duration.
- `GetOwner` reports a lease as held until its expiry commits, which is at least one duration after the last renewal.
- Owner names are not authenticated.
- Each expiry is a log entry; very many short leases cost log writes.
