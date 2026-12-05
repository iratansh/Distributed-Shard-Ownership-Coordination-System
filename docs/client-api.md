# Client API

The client protocol and the guarantees of every operation (ROADMAP M6). Design: [ADR-0009](decisions/0009-client-protocol-and-sessions.md). Schema: `protocol/src/main/proto/dsoc/client/v1/client.proto`. Java client: `client` module, `dsoc.client.DsocClient`.

## Connecting

A client connects to any node's `client_listen` address and sends `Hello` with the protocol version (1) and the cluster ID. The node answers `Welcome` (with its node ID), or an error, and closes, if the version or cluster ID does not match. Frames follow [ADR-0002](decisions/0002-wire-format.md); the frame type is a `MessageType`.

Commands (anything that changes state) must reach the leader. A follower answers `NOT_LEADER` with the leader's node ID if it knows it; the client reconnects there. Reads can be served by any node.

## Operations and guarantees

"Linearizable" means: the operation appears to take effect at a single instant between its request and its response, consistent with every other operation's order (ROADMAP D3, Raft through Ratis).

| Operation | Kind | Guarantee | On failure |
|---|---|---|---|
| `OpenSession(timeout)` | command | Linearizable. Returns a new session ID (the log index of the command). Not idempotent: a retry may open a second session, which expires unused. | Retry. |
| `Write(key, value)` | command, in a session | Linearizable. Applied **at most once** per `(session, sequence)`; the response carries the register's new revision, the log index of the write. | Retry with the same sequence: returns the first result if it was already applied. |
| `CompareAndSet(key, expected_revision, value)` | command, in a session | Linearizable. Writes only if the register's current revision equals `expected_revision` (0 = must not exist); otherwise reports the current revision and changes nothing. At most once per `(session, sequence)`. | As `Write`. |
| `Read(key)` | query | Linearizable (Ratis ReadIndex, on the leader or a follower), except for a window after a leader is deposed: see the [known limitation](consensus.md#commands-and-queries). Returns value and revision, or not found. | Retry; reads have no effect. |
| `KeepAlive` | command, in a session | Extends the session's idle timeout. At most once per `(session, sequence)`. | Retry. |
| `CloseSession` | command, in a session | Ends the session; its recorded result is discarded. | `UNKNOWN_SESSION` on a retry means it is closed. |
| `AcquireLease(resource, owner, duration)` | command, in a session | Linearizable. Grants the lease if the resource is free; the fencing token is the grant's log index, higher than every earlier grant's. Otherwise reports the holder. Returns `valid_for_ms`: act as owner only until your send time plus this. At most once per `(session, sequence)`: a retry returns the same grant. | As `Write`. |
| `RenewLease(resource, token)` | command, in a session | Linearizable. Extends the lease if `token` still holds it (same token, new `valid_for_ms` from this request's send time); otherwise reports it lost. | As `Write`. |
| `ReleaseLease(resource, token)` | command, in a session | Linearizable. Ends the lease if `token` still holds it. | As `Write`. |
| `GetOwner(resource)` | query | Linearizable, with the same caveat as `Read`. The current holder and token, or free. A lease is held until its expiry commits, at least one duration after its last renewal. | Retry. |
| `CreateShardMap(name, shard_count, max_concurrent_moves)` | command, in a session | Linearizable. Creates a shard map; a repeat with the same settings is a no-op (`SHARD_MAP_EXISTS` if different). | As `Write`. |
| `JoinShardMap(map, member, duration)` | command, in a session | Linearizable. Joins as a member with a membership lease; rebalances. Returns the member's shards and `valid_for_ms`. `ALREADY_MEMBER` if the name is held. | As `Write`. |
| `RenewMembership(map, member, token)` | command, in a session | Linearizable heartbeat. Returns the member's shards (`OWNED` or handing off), valid until the send time plus `valid_for_ms`; `member = false` if the membership is gone. | As `Write`. |
| `AcknowledgeHandoff(map, shard, token)` | command, in a session | Linearizable. "Stopped using this shard": completes its handoff to the next owner. | As `Write`. |
| `LeaveShardMap(map, member, token)` | command, in a session | Linearizable. Leaves; the member's shards move at once. | As `Write`. |
| `GetShardMap(map)` | query | Linearizable. Members, every shard's state, owner and token, and completed moves. | Retry. |
| `GetClusterStatus` | local | **Not linearizable.** The answering node's role, term, leader, applied index, and milliseconds since it last heard from each peer. For operators. | Retry. |
| `WatchOwnership(resource)` | stream | **Not linearizable.** The current owner, then every change one node applies, each with the log index it reflects; may lag, may skip intermediate owners. The node re-sends the current state every 2 s. For reacting, never as proof of ownership. | Reconnect (to any node) and watch again; drop events older than ones already seen. |

### Leases and fencing

Leases are decided by the leader's monotonic clock, not by timestamps; see [lease-design.md](lease-design.md) for the timing argument and every clock and pause assumption ([ADR-0010](decisions/0010-leases-and-fencing.md)). In short:

- The cluster expires a lease no earlier than one duration after it applied the last grant or renewal, and a new leader waits a full duration after taking over.
- A holder may act until its request's **send time** plus `valid_for_ms` = duration − (2 % + 100 ms), on its own monotonic clock. `DsocClient` measures from the first attempt of a retried request.
- A holder can still pause past its window. Every resource it changes must reject tokens lower than one it has seen (`FencingGuard` in the client library).

### Shard maps

See [sharding.md](sharding.md) ([ADR-0011](decisions/0011-sharding.md)). A worker may use a shard only while its latest renewal listed it as owned and that renewal is still valid (the same timing rule as leases); when a renewal shows the shard handing off, it stops and acknowledges. `ShardWorker` in the client library does this. Shard tokens increase with every new owner, for fencing.

### Revisions

A register's revision is the Raft log index of its last write. Revisions are strictly increasing across all registers, leaders and restarts, so a later write always has a higher revision than an earlier one. Leases (M7) will use the same property for fencing tokens.

### Exactly-once, precisely

- The cluster applies each `(session, sequence)` at most once, even if the request is delivered many times, to different leaders, before and after a snapshot or a restart of every node.
- A repeated sequence returns the result recorded when it was first applied, even if the register has changed since.
- A sequence below the session's last is rejected (`STALE_SEQUENCE`) and not applied. So once a client moves on to the next sequence, an earlier request still in flight can no longer take effect.
- If the session has expired, the command is rejected (`UNKNOWN_SESSION`) and not applied. If an earlier attempt with the same sequence reached the cluster before the expiry, that attempt may have been applied, and the outcome is unknown.

`DsocClient` uses these rules: it resends a command with the same sequence until it gets an answer, so a command that returns normally was applied exactly once. A command that throws reports `mayHaveBeenApplied()`.

### Sessions and time

- A session expires after `timeout` (1 s to 1 h, default 30 s) without a command in it. Time is **cluster time**: the largest wall-clock time stamped on any command so far by the node that submitted it. It only moves forward, and only when commands are applied.
- `DsocClient` sends a keep-alive whenever its session has been idle for a third of the timeout.
- Clock assumptions: node clocks are kept roughly in sync (NTP). Skew between nodes changes when sessions expire, which can surprise a client with `UNKNOWN_SESSION`, but never causes a command to be applied twice.

## Errors

| Code | Meaning | Was it applied? |
|---|---|---|
| `NOT_LEADER` | Ask `leader_hint` (0 = unknown). | Possibly, for a command that was in flight when leadership changed: retry with the same sequence. |
| `UNAVAILABLE` | No answer in time (election, lost quorum, overload). | Possibly: retry with the same sequence. |
| `UNKNOWN_SESSION` | Session expired, closed or never opened. | Not this attempt. |
| `STALE_SEQUENCE` | Sequence below the session's last. | No. |
| `INVALID_ARGUMENT` | Empty or too-long key, resource or owner (256 bytes), too-large value (64 KiB), missing session, bad session timeout or lease duration (1 s to 10 min). | No. |
| `RESOURCE_EXHAUSTED` | Too many sessions (100,000), leases (100,000), requests in flight on the connection (1,024) or watches on it (1,024). | No. |
| `BAD_REQUEST` | Malformed request. | No. |
| `UNKNOWN_SHARD_MAP`, `SHARD_MAP_EXISTS`, `ALREADY_MEMBER` | Shard map errors. | No. |
| `WRONG_CLUSTER`, `UNSUPPORTED_VERSION` | Handshake failures. | — |

## Limits

- Keys, resources and owner names: 1–256 bytes of UTF-8. Values: up to 64 KiB. Lease durations: 1 s to 10 min. Frames from clients: up to 1 MiB.
- One outstanding command per session (the Java client enforces this); use several clients for concurrency.
- No authentication or encryption.
