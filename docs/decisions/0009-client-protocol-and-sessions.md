# ADR-0009: Client protocol and exactly-once sessions

- **Status:** Accepted
- **Date:** 2026-12-03

## Context

Until M6, the replicated registers were only reachable through Ratis's own client, and duplicate suppression relied on Ratis's retry cache. That cache is in memory: it is lost when a server restarts and entries expire after a minute, so a client that retries a write across a restart can apply it twice (documented as a known gap in M4 and M5).

AGENTS.md asks for a client API over our own networking layer (§4.7), clearly defined idempotency for retried operations (§5.3), and leader changes that never compromise committed state (§4.2). ROADMAP M6 adds not-leader responses with a leader hint and a `(client_id, sequence_number)` table in the replicated state machine.

## Problem

1. What does the client protocol look like on the wire?
2. What happens when a client talks to a follower?
3. How are retried commands applied exactly once, across leader changes and restarts?
4. How is session state bounded without breaking determinism?

## Considered alternatives

**Not-leader handling**

- **Forward to the leader.** Clients may connect anywhere, but every follower needs a client connection to the leader, and an extra hop adds latency and failure modes.
- **Redirect with a hint.** Followers answer `NOT_LEADER` with the leader's node ID; the client reconnects. Chosen: simpler, and clients already list every node.

**Deduplication**

- **Ratis's retry cache only.** No work, but not durable (see Context).
- **Client sessions in the replicated state** (Raft dissertation §6.3). Chosen: deduplication state is part of the log and snapshots, so it survives leader changes and restarts.

**Session expiry**

- **Never expire.** Unbounded memory.
- **Expire by count** (evict the least recently used beyond N sessions). Deterministic without time, but a burst of new clients can evict an active one.
- **Expire by time, with leader-stamped times.** Chosen. Replicas never read clocks; time enters only as values in commands.

**Client library**

- **Asynchronous client on the M2 event loop.** Pipelining, but more machinery; a session can have only one outstanding command anyway.
- **Blocking client, one operation at a time.** Chosen for M6; concurrency comes from several clients.

## Decision

### Protocol

- ADR-0002 frames on `client_listen`; message types `HELLO`, `HELLO_REPLY`, `REQUEST`, `RESPONSE` (`protocol/.../dsoc/client/v1/client.proto`). The client protocol is versioned separately from the replicated-log format.
- **Handshake:** the client sends its protocol version and the cluster ID; the node answers with its node ID, or `UNSUPPORTED_VERSION` / `WRONG_CLUSTER` and closes.
- **Requests** carry a client-chosen `request_id`, echoed in the response. Several may be in flight per connection (at most 1024); responses may arrive in any order.
- Each node serves clients on one event-loop thread. Requests are submitted to the node's own Raft member without blocking; completions are posted back to the loop. A request without an answer within 5 s gets `UNAVAILABLE`.

### Not the leader

The node submits every request to its own Ratis member. If that member is not the leader, Ratis says so, and the node answers `NOT_LEADER` with the leader's node ID when known. Followers do serve reads: Ratis's linearizable read path asks the leader for a read index.

### Sessions (exactly-once)

- `OpenSession` is a replicated command; the session ID is its log index. Commands that change state carry `(session_id, sequence)`, with sequences 1, 2, 3, ...
- The state machine records each session's last sequence and the encoded result of that command:
  - a higher sequence is applied and recorded (gaps are allowed, so a client can give up on a command and move on);
  - the last sequence again returns the recorded result without applying anything;
  - a lower sequence is rejected (`STALE_SEQUENCE`) without applying anything, so a command a client gave up on cannot take effect after a later one;
  - an unknown or expired session is rejected (`UNKNOWN_SESSION`) without applying anything.
- Sessions, their recorded results and the cluster time are part of the snapshot, so all of this survives leader changes and restarts.
- **Time.** The node that submits a command stamps it with its wall-clock time. The state keeps a monotonic cluster time, `max(cluster time, stamp)`, and expires sessions idle for longer than their timeout (1 s to 1 h, default 30 s). Clients send keep-alives (also commands) while idle.
- At most 100,000 sessions; beyond that, `OpenSession` is rejected (`RESOURCE_EXHAUSTED`).

### Client library (`client` module)

`DsocClient` opens a session on first use, numbers commands, and resends a command with the **same** sequence after any failure that leaves its outcome open (timeouts, lost connections, `NOT_LEADER`, `UNAVAILABLE`), following leader hints, until an operation timeout. A command that returns normally was applied exactly once. One that fails says whether it may have been applied.

## Tradeoffs

- **Clock assumptions.** Session expiry depends on node clocks being roughly in sync (NTP). A node whose clock runs ahead makes sessions expire early, and one behind makes them live longer. Either way a command on an expired session is rejected, never applied twice: skew costs liveness (a client sees `UNKNOWN_SESSION`), not safety. Commands carry stamps, so replicas agree regardless of their own clocks.
- **A command on an expired session has an unknown outcome** if an earlier attempt might have reached the cluster before expiry. The client reports this as "may have been applied".
- **Opening a session is not idempotent.** A retried `OpenSession` can leave an extra session behind until it expires.
- **One outstanding command per session.** Only the last result is recorded. Pipelining would need a window of recorded results.
- **Every keep-alive is a log entry.** Thousands of idle clients would cost log writes; batching or leader-local leases for liveness are possible later.
- **Ratis's retry cache still exists.** Our requests use unique call IDs, so it never deduplicates them. It still holds an entry per request for its expiry time, which costs memory at high request rates (to measure in M10).
- **Mixed versions.** The new command kinds would be rejected by older replicas, so all nodes must be upgraded together (as for any new command kind, ADR-0007).
- **No authentication.** Anyone who can reach `client_listen` can use the cluster (private networking, ADR-0006).

## Consequences

- The M5 chaos tests now drive the cluster through the client API. The checker rejects any value observed at two revisions, so a command applied twice would fail the test.
- A deterministic integration test resends an identical command to a new leader after the first leader is killed, after the register is overwritten, and after a snapshot and a restart of every node, and checks that it is never applied again.
- Leases (M7) will be session-scoped commands: a session is the natural owner identity, and its keep-alives are the natural lease renewal channel.
- See [docs/client-api.md](../client-api.md) for each operation's guarantees.
