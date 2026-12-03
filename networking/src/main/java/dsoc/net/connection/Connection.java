package dsoc.net.connection;

import dsoc.core.logging.Logger;
import dsoc.net.io.ByteQueue;
import dsoc.net.io.EventLoop;
import dsoc.net.protocol.Frame;
import dsoc.net.protocol.FrameDecoder;
import dsoc.net.protocol.FrameFormat;
import dsoc.net.protocol.FrameFormatException;
import dsoc.net.tcp.SocketAddresses;
import java.io.IOException;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.time.Duration;

/**
 * A framed, nonblocking TCP connection driven by an {@link EventLoop}. Loop-thread only.
 *
 * <p>Callbacks:
 *
 * <ul>
 *   <li>{@code onFrame} runs for every complete frame; the payload is valid only during the call.
 *       It may call {@link #send} or {@link #close}.
 *   <li>{@code onClose} runs exactly once when the connection closes, always from a posted task,
 *       never from inside a Connection method, so callers never handle re-entrant callbacks.
 * </ul>
 */
public final class Connection {

    @FunctionalInterface
    public interface FrameHandler {
        void onFrame(Connection connection, Frame frame);
    }

    @FunctionalInterface
    public interface CloseHandler {
        /** {@code cause} is null for {@link CloseReason#LOCAL} and {@link CloseReason#PEER_CLOSED}. */
        void onClose(Connection connection, CloseReason reason, Throwable cause);
    }

    public record Callbacks(FrameHandler onFrame, CloseHandler onClose) {}

    private static final int READ_CHUNK_SIZE = 64 * 1024;
    // Bounds the work done for one connection per loop iteration, so a fast
    // sender cannot starve other connections. Level-triggered readiness reports
    // the socket again if data remains.
    private static final int MAX_READS_PER_EVENT = 16;

    private final EventLoop loop;
    private final SocketChannel channel;
    private final String peer;
    private final ConnectionOptions options;
    private final Callbacks callbacks;
    private final Logger log;
    private final FrameDecoder decoder;
    private final ByteQueue outbound = new ByteQueue();

    private EventLoop.Watch watch;
    private EventLoop.Timer idleTimer;
    private long lastReceiveNanos;
    private boolean open;
    private boolean writeInterest;

    private Connection(
            EventLoop loop, SocketChannel channel, ConnectionOptions options, Callbacks callbacks, Logger log) {
        this.loop = loop;
        this.channel = channel;
        this.peer = describePeer(channel);
        this.options = options;
        this.callbacks = callbacks;
        this.log = log;
        this.decoder = new FrameDecoder(options.maxFramePayload());
    }

    /**
     * Takes ownership of a connected socket and starts reading. If setup fails, the connection is
     * returned already closed and {@code onClose} is posted.
     */
    public static Connection open(
            EventLoop loop, SocketChannel channel, ConnectionOptions options, Callbacks callbacks, Logger log) {
        loop.checkInLoopThread();
        final Connection connection = new Connection(loop, channel, options, callbacks, log);
        connection.start();
        return connection;
    }

    /**
     * Sends one frame. When nothing is queued, the frame is written straight from {@code
     * payload} with one gathering write, and only what the kernel does not accept is copied into
     * the outbound queue. The position of {@code payload} is not changed.
     */
    public SendResult send(int type, ByteBuffer payload) {
        loop.checkInLoopThread();
        if (!open) {
            return SendResult.CLOSED;
        }
        final int size = payload.remaining();
        if (size > options.maxFramePayload()) {
            return SendResult.TOO_LARGE;
        }
        if ((long) outbound.size() + FrameFormat.HEADER_SIZE + size > options.maxOutboundBytes()) {
            return SendResult.BACKPRESSURE;
        }

        final ByteBuffer header = FrameFormat.encodeHeader(type, size);
        final ByteBuffer body = payload.duplicate();
        if (outbound.isEmpty()) {
            try {
                writeDirect(header, body);
            } catch (IOException e) {
                closeWith(CloseReason.IO_ERROR, e);
                return SendResult.CLOSED;
            }
        }
        outbound.append(header);
        outbound.append(body);
        if (!outbound.isEmpty()) {
            setWriteInterest(true);
        }
        return open ? SendResult.QUEUED : SendResult.CLOSED;
    }

    public SendResult send(int type, byte[] payload) {
        return send(type, ByteBuffer.wrap(payload));
    }

    /** Closes immediately, discarding queued output. Idempotent. */
    public void close() {
        loop.checkInLoopThread();
        closeWith(CloseReason.LOCAL, null);
    }

    public boolean isOpen() {
        return open;
    }

    public int outboundBytes() {
        return outbound.size();
    }

    /** The peer's address, for logging. */
    public String peer() {
        return peer;
    }

    private void start() {
        open = true;
        lastReceiveNanos = loop.nanoTime();
        try {
            channel.configureBlocking(false);
            channel.setOption(StandardSocketOptions.TCP_NODELAY, true);
            if (options.socketBufferSize() > 0) {
                channel.setOption(StandardSocketOptions.SO_SNDBUF, options.socketBufferSize());
                channel.setOption(StandardSocketOptions.SO_RCVBUF, options.socketBufferSize());
            }
            watch = loop.watch(channel, SelectionKey.OP_READ, this::onReady);
        } catch (IOException e) {
            closeWith(CloseReason.IO_ERROR, e);
            return;
        }
        if (options.idleTimeout().isPositive()) {
            scheduleIdleCheck(options.idleTimeout());
        }
    }

    private void onReady(int readyOps) {
        if (open && (readyOps & SelectionKey.OP_READ) != 0) {
            handleReadable();
        }
        if (open && (readyOps & SelectionKey.OP_WRITE) != 0) {
            handleWritable();
        }
    }

    private void handleReadable() {
        final int want = chunk(READ_CHUNK_SIZE);
        for (int i = 0; i < MAX_READS_PER_EVENT && open; i++) {
            final int n;
            try {
                n = decoder.readFrom(channel, want);
            } catch (IOException e) {
                closeWith(CloseReason.IO_ERROR, e);
                return;
            }
            if (n < 0) {
                closeWith(CloseReason.PEER_CLOSED, null);
                return;
            }
            if (n == 0) {
                return;
            }
            lastReceiveNanos = loop.nanoTime();
            deliverFrames();
            if (n < want) {
                return; // Drained for now.
            }
        }
    }

    private void deliverFrames() {
        while (open) {
            final Frame frame;
            try {
                frame = decoder.next();
            } catch (FrameFormatException e) {
                log.warn("closing connection to {}: {}", peer, e.getMessage());
                closeWith(CloseReason.PROTOCOL_ERROR, e);
                return;
            }
            if (frame == null) {
                return;
            }
            if (callbacks.onFrame() != null) {
                callbacks.onFrame().onFrame(this, frame);
            }
        }
    }

    private void handleWritable() {
        while (open && !outbound.isEmpty()) {
            final int n;
            try {
                n = outbound.writeTo(channel, chunk(Integer.MAX_VALUE));
            } catch (IOException e) {
                closeWith(CloseReason.IO_ERROR, e);
                return;
            }
            if (n == 0) {
                return; // Socket buffer full; wait for the next OP_WRITE.
            }
        }
        if (open) {
            setWriteInterest(false);
        }
    }

    /** Writes as much of header + body as the socket accepts, advancing their positions. */
    private void writeDirect(ByteBuffer header, ByteBuffer body) throws IOException {
        final int limit = options.ioChunkLimit();
        if (limit <= 0) {
            channel.write(new ByteBuffer[] {header, body});
            return;
        }
        // Temporarily shrink the buffers' limits so at most `limit` bytes are offered.
        final int headerLimit = header.limit();
        final int bodyLimit = body.limit();
        final int fromHeader = Math.min(header.remaining(), limit);
        header.limit(header.position() + fromHeader);
        body.limit(body.position() + Math.min(body.remaining(), limit - fromHeader));
        try {
            channel.write(new ByteBuffer[] {header, body});
        } finally {
            header.limit(headerLimit);
            body.limit(bodyLimit);
        }
    }

    private int chunk(int size) {
        return options.ioChunkLimit() > 0 ? Math.min(size, options.ioChunkLimit()) : size;
    }

    private void setWriteInterest(boolean enabled) {
        if (writeInterest != enabled) {
            writeInterest = enabled;
            watch.setInterest(SelectionKey.OP_READ | (enabled ? SelectionKey.OP_WRITE : 0));
        }
    }

    private void scheduleIdleCheck(Duration delay) {
        idleTimer = loop.runAfter(delay, this::checkIdle);
    }

    private void checkIdle() {
        idleTimer = null;
        if (!open) {
            return;
        }
        // One timer per connection, re-armed for the remaining time, instead of
        // rescheduling on every read.
        final long idleNanos = loop.nanoTime() - lastReceiveNanos;
        final long timeoutNanos = options.idleTimeout().toNanos();
        if (idleNanos >= timeoutNanos) {
            closeWith(CloseReason.IDLE_TIMEOUT, null);
            return;
        }
        scheduleIdleCheck(Duration.ofNanos(timeoutNanos - idleNanos));
    }

    private void closeWith(CloseReason reason, Throwable cause) {
        if (!open) {
            return;
        }
        open = false;
        if (watch != null) {
            watch.cancel();
        }
        if (idleTimer != null) {
            idleTimer.cancel();
            idleTimer = null;
        }
        try {
            channel.close();
        } catch (IOException ignored) {
            // Already closing; nothing useful to do.
        }
        outbound.clear();

        log.debug("connection to {} closed: {}{}", peer, reason, cause != null ? ": " + cause.getMessage() : "");
        if (callbacks.onClose() != null) {
            loop.post(() -> callbacks.onClose().onClose(this, reason, cause));
        }
    }

    private static String describePeer(SocketChannel channel) {
        try {
            return SocketAddresses.format(channel.getRemoteAddress());
        } catch (IOException e) {
            return "<unknown>";
        }
    }
}
