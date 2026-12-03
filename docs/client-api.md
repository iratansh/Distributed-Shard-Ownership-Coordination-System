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
| `Read(key)` | query | Linearizable (Ratis ReadIndex, on the leader or a follower). Returns value and revision, or not found. | Retry; reads have no effect. |
| `KeepAlive` | command, in a session | Extends the session's idle timeout. At most once per `(session, sequence)`. | Retry. |
| `CloseSession` | command, in a session | Ends the session; its recorded result is discarded. | `UNKNOWN_SESSION` on a retry means it is closed. |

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
| `INVALID_ARGUMENT` | Empty or too-long key (256 bytes), too-large value (64 KiB), missing session, bad timeout. | No. |
| `RESOURCE_EXHAUSTED` | Too many sessions (100,000) or requests in flight on the connection (1,024). | No. |
| `BAD_REQUEST` | Malformed request. | No. |
| `WRONG_CLUSTER`, `UNSUPPORTED_VERSION` | Handshake failures. | — |

## Limits

- Keys: 1–256 bytes of UTF-8. Values: up to 64 KiB. Frames from clients: up to 1 MiB.
- One outstanding command per session (the Java client enforces this); use several clients for concurrency.
- No authentication or encryption.
