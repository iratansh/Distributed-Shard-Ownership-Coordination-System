package dsoc.net.connection;

import dsoc.net.protocol.FrameFormat;
import java.time.Duration;

/**
 * Per-connection settings.
 *
 * @param maxFramePayload largest payload accepted from the peer, and allowed in send()
 * @param maxOutboundBytes upper bound on bytes queued but not yet written; send() refuses frames
 *     that would exceed it (backpressure)
 * @param idleTimeout close the connection if nothing is received for this long; zero disables
 * @param socketBufferSize if positive, sets SO_SNDBUF and SO_RCVBUF
 * @param ioChunkLimit testing aid: if positive, caps the bytes passed to each read or write call,
 *     forcing partial reads and writes
 */
public record ConnectionOptions(
        int maxFramePayload,
        int maxOutboundBytes,
        Duration idleTimeout,
        int socketBufferSize,
        int ioChunkLimit) {

    public static final ConnectionOptions DEFAULTS = new ConnectionOptions(
            FrameFormat.DEFAULT_MAX_PAYLOAD, 64 * 1024 * 1024, Duration.ZERO, 0, 0);

    public ConnectionOptions withMaxFramePayload(int value) {
        return new ConnectionOptions(value, maxOutboundBytes, idleTimeout, socketBufferSize, ioChunkLimit);
    }

    public ConnectionOptions withMaxOutboundBytes(int value) {
        return new ConnectionOptions(maxFramePayload, value, idleTimeout, socketBufferSize, ioChunkLimit);
    }

    public ConnectionOptions withIdleTimeout(Duration value) {
        return new ConnectionOptions(maxFramePayload, maxOutboundBytes, value, socketBufferSize, ioChunkLimit);
    }

    public ConnectionOptions withSocketBufferSize(int value) {
        return new ConnectionOptions(maxFramePayload, maxOutboundBytes, idleTimeout, value, ioChunkLimit);
    }

    public ConnectionOptions withIoChunkLimit(int value) {
        return new ConnectionOptions(maxFramePayload, maxOutboundBytes, idleTimeout, socketBufferSize, value);
    }
}
