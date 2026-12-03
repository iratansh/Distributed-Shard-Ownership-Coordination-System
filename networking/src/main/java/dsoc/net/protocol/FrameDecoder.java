package dsoc.net.protocol;

import dsoc.net.io.ByteQueue;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ReadableByteChannel;
import java.util.Optional;

/**
 * Incrementally decodes frames from a byte stream.
 *
 * <p>Bytes may arrive in arbitrary pieces. The header is validated as soon as it is complete, so
 * an oversized or malformed frame is rejected before its payload is buffered. Errors are sticky:
 * once {@link #next()} throws, it keeps throwing, and the connection should be closed.
 *
 * <p>Not thread-safe.
 */
public final class FrameDecoder {

    private final ByteQueue buffer = new ByteQueue();
    private final int maxPayloadSize;
    private int returned; // Size of the frame last returned by next(), consumed lazily.
    private FrameError error;

    public FrameDecoder() {
        this(FrameFormat.DEFAULT_MAX_PAYLOAD);
    }

    public FrameDecoder(int maxPayloadSize) {
        this.maxPayloadSize = maxPayloadSize;
    }

    /** Reads up to {@code maxBytes} from {@code channel} directly into the decoder. */
    public int readFrom(ReadableByteChannel channel, int maxBytes) throws IOException {
        dropReturnedFrame();
        return buffer.readFrom(channel, maxBytes);
    }

    public void append(byte[] bytes) {
        append(bytes, 0, bytes.length);
    }

    public void append(byte[] bytes, int offset, int length) {
        dropReturnedFrame();
        buffer.append(bytes, offset, length);
    }

    /**
     * Extracts the next complete frame.
     *
     * @return the frame, or {@code null} if more bytes are needed. The frame's payload is valid
     *     until the next call to any method of this decoder.
     * @throws FrameFormatException if the stream is malformed (and on every later call)
     */
    public Frame next() throws FrameFormatException {
        if (error != null) {
            throw new FrameFormatException(error);
        }
        dropReturnedFrame();
        if (buffer.size() < FrameFormat.HEADER_SIZE) {
            return null;
        }

        final byte[] data = buffer.array();
        final int start = buffer.readOffset();
        if (FrameFormat.readInt(data, start) != FrameFormat.MAGIC) {
            throw fail(FrameError.BAD_MAGIC);
        }
        if (FrameFormat.readUnsignedShort(data, start + 4) != FrameFormat.VERSION) {
            throw fail(FrameError.UNSUPPORTED_VERSION);
        }
        if (FrameFormat.readInt(data, start + 12) != 0) {
            throw fail(FrameError.NONZERO_RESERVED);
        }
        final long payloadSize = Integer.toUnsignedLong(FrameFormat.readInt(data, start + 8));
        if (payloadSize > maxPayloadSize) {
            throw fail(FrameError.PAYLOAD_TOO_LARGE);
        }

        final int frameSize = FrameFormat.HEADER_SIZE + (int) payloadSize;
        if (buffer.size() < frameSize) {
            return null;
        }
        final int type = FrameFormat.readUnsignedShort(data, start + 6);
        final ByteBuffer payload =
                ByteBuffer.wrap(data, start + FrameFormat.HEADER_SIZE, (int) payloadSize)
                        .slice()
                        .asReadOnlyBuffer();
        returned = frameSize;
        return new Frame(type, payload);
    }

    public Optional<FrameError> error() {
        return Optional.ofNullable(error);
    }

    /** Bytes received but not yet returned as part of a frame. */
    public int bufferedBytes() {
        return buffer.size() - returned;
    }

    private FrameFormatException fail(FrameError frameError) {
        error = frameError;
        return new FrameFormatException(frameError);
    }

    private void dropReturnedFrame() {
        if (returned > 0) {
            buffer.consume(returned);
            returned = 0;
        }
    }
}
