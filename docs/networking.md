# Networking layer

Status: **implemented**, in Java ([ADR-0004](decisions/0004-implementation-language-java.md)). `dsoc-node` serves the **client API** on it ([client-api.md](client-api.md), [ADR-0009](decisions/0009-client-protocol-and-sessions.md)): one event-loop thread per node owns the listener and every client connection. Raft traffic between nodes uses Apache Ratis's own gRPC transport ([ADR-0005](decisions/0005-consensus-apache-ratis.md)), not this layer. The Java client library (`client` module) uses the frame codec over a blocking socket.

The networking layer moves framed messages between processes over TCP. It knows nothing about Raft, membership or leases. Code lives in the `networking` module, packages `dsoc.net.*`.

## Components

| Component | Class | Role |
|-----------|-------|------|
| Event loop | `dsoc.net.io.EventLoop` | Single-threaded NIO `Selector` reactor (epoll on Linux): channel watches, timers, cross-thread task queue. |
| Byte queue | `dsoc.net.io.ByteQueue` | Growable contiguous FIFO buffer; channel reads land directly in it. |
| Frame codec | `dsoc.net.protocol.FrameFormat`, `FrameDecoder` | Encoder and incremental decoder for the [ADR-0002](decisions/0002-wire-format.md) frame format. |
| Addresses | `dsoc.net.tcp.SocketAddresses` | Numeric IPv4/IPv6 parsing (never does DNS) and formatting. |
| Resolver | `dsoc.net.tcp.Resolver` | Runs `InetAddress.getAllByName` on a worker thread and posts results to the loop. |
| Listener | `dsoc.net.tcp.TcpListener` | Nonblocking accept loop. |
| Connection | `dsoc.net.connection.Connection` | Framed connection: partial I/O, backpressure, idle timeout. |
| Connector | `dsoc.net.tcp.Connector` | Keeps one outbound connection alive, reconnecting with jittered exponential backoff. |
| Backoff | `dsoc.net.tcp.Backoff` | Jittered exponential delay sequence. |

The `tools` module contains an `EchoServer` and the `dsoc-echo` demo built on these components. The `networking` test fixtures provide `LoopThread`, which runs a loop on a background thread for tests.

## Threading model

- Each `EventLoop` runs on one thread, the one that calls `run()`. Every object registered with a loop (listeners, connections, connectors) is created, used and closed on that thread. Their public methods check this at runtime and throw `IllegalStateException` when called from another thread. Java has no ThreadSanitizer, so this check is the main guard against accidental sharing.
- `EventLoop.post()` and `EventLoop.stop()` are the only thread-safe entry points. Other threads hand work to a loop by posting a task. The queue is a lock-protected list swapped out once per iteration; `Selector.wakeup()` interrupts a blocking select.
- The `Resolver` worker thread is the only other thread in the networking layer. It touches no loop state and delivers results through `post()`.
- Nothing in the loop blocks, with one exception: the stderr log sink writes synchronously (see Limitations).

Each loop iteration: select (timeout = next timer deadline, or immediate if tasks are queued) → readiness callbacks → expired timers → posted tasks. Readiness is level-triggered. A callback may cancel any watch, including its own; readiness already collected for a cancelled watch is skipped.

Timers live in a priority queue with lazy cancellation. Timers created while timers are firing wait for the next iteration, so a zero-delay timer that reschedules itself cannot starve I/O.

**NIO registration pitfall.** A channel whose selection key was cancelled cannot be registered again with the same selector until the next select. When a `Connector` hands a freshly connected socket to a `Connection`, `EventLoop.watch()` therefore re-targets the channel's existing live registration instead of creating a new one.

## Lifetimes

- Garbage collection removes the C++ version's lifetime hazards (use-after-free when a callback drops the last reference). What remains is a state question: once a connection or connector is closed, late callbacks must do nothing. Each component checks its own state (`open`, connector state, generation counter) before acting on a posted result.
- `onClose` is always delivered from a posted task, never from inside `send()` or `close()`, so callers never handle re-entrant callbacks. It fires exactly once per connection.
- A `Resolver` should be closed before its loop. Closing drops queued lookups and waits briefly for one in progress.

## Connection behaviour

- **Framing:** a 16-byte header and a payload ([ADR-0002](decisions/0002-wire-format.md)). The header is validated as soon as its 16 bytes arrive, so an oversized or corrupt frame closes the connection before any payload is buffered. Message types are unsigned 16-bit values (0–65535).
- **Reads:** data goes straight into the decoder's byte array (up to 64 KiB per read, at most 16 reads per readiness event so one connection cannot monopolize the loop). Each decoded frame exposes a read-only `ByteBuffer` view of its payload, valid only during the callback.
- **Writes:** if nothing is queued, `send()` writes header and payload directly with one gathering write, copying only what the kernel does not accept into the outbound queue. Otherwise the frame is appended and `OP_WRITE` interest is enabled until the queue drains. `send()` never changes the caller's buffer position.
- **Backpressure:** `send()` returns `BACKPRESSURE` (and queues nothing) if the frame would push queued bytes past `maxOutboundBytes`. The caller decides what to do: drop, retry later, or close.
- **Idle timeout:** optional. If nothing is received for `idleTimeout`, the connection closes. Each connection has a single timer, re-armed for the remaining time, rather than rescheduled on every read.
- **Close reasons:** `LOCAL`, `PEER_CLOSED`, `IO_ERROR`, `PROTOCOL_ERROR`, `IDLE_TIMEOUT`.
- `TCP_NODELAY` is set on every connection (latency over batching; batching belongs at a higher level).

## Reconnection

`Connector` runs: resolve → try each resolved address in order (with a per-address connect timeout) → connected → (on close) back off → resolve again. Re-resolving on each attempt picks up DNS changes, subject to the JVM's DNS cache (`networkaddress.cache.ttl`, 30 s by default).

Backoff starts at `initial` and doubles up to `max`. Each delay is drawn uniformly from `[d/2, d]` so peers that disconnect together do not retry in lockstep. The backoff resets when a connection is established.

A connect that succeeds with local address == remote address (a TCP self-connection, possible when dialing an unused local ephemeral port) is treated as refused.

## Testing

- **Unit** (`networking/src/test`): byte-queue behaviour; frame encoding and every decoder error, including lengths above the signed-int range; a property test that random frames split at random boundaries decode exactly; a random-input robustness test; timer ordering and cancellation; cross-thread `post`/`stop`; cancelling watches during dispatch; loop-thread confinement; connection tests over a real loopback socket pair (close semantics, peer close, protocol errors, idle timeout, forced 3-byte reads, closing from inside a frame callback).
- **Integration** (`tools/src/integrationTest`): real TCP on loopback, with the server and client on separate loop threads. Covers in-order echo, forced 7-byte reads and writes on both sides, 1 MiB frames through 32 KiB socket buffers, hostname resolution, reconnect after the server drops connections, reconnect after the server restarts, retries with backoff while nothing listens, idle-timeout close, traffic keeping a connection alive, a garbage-sending client being dropped, and backpressure against a peer that never reads.

All tests pass on macOS (JDK 25); the networking and integration suites also passed 10 consecutive reruns. Linux runs happen in CI.

## Limitations and known gaps

- **No authentication or encryption.** Any host that can reach a port can connect. The deployment relies on private networking and VPC firewall rules ([deployment.md](deployment.md), ADR-0006).
- **No graceful close.** `close()` discards queued output.
- **Backoff resets on connect.** A peer that accepts and then immediately closes (for example, rejecting a handshake) causes fast reconnects. Nothing uses `Connector` against nodes yet: the client library has its own retry loop with backoff, and stops on handshake rejections (ADR-0009).
- **One resolver thread.** A slow DNS lookup delays other lookups queued behind it.
- **Synchronous logging.** `StderrSink` can block the loop if stderr is a full pipe.
- **Frames have no checksum** ([ADR-0002](decisions/0002-wire-format.md)).
- **Allocation on hot paths.** Each decoded frame allocates a small view object, each send allocates a header array, and heap `ByteBuffer`s are copied into temporary direct buffers inside NIO. Direct buffers and pooling remain candidates, to be justified by measurement.
- **Measurements** of the frame codec and of end-to-end client latency are in [performance.md](performance.md); no performance claims are made here.
