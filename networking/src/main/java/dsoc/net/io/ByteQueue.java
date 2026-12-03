package dsoc.net.io;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;

/**
 * A growable FIFO byte queue backed by one contiguous array.
 *
 * <p>Readable bytes are always contiguous, so they can be parsed in place or handed to a single
 * channel write. Channel reads land directly in the array, with no intermediate copy.
 *
 * <p>Not thread-safe.
 */
public final class ByteQueue {

    /**
     * Capacity above which the storage is released when the queue drains, so one unusually large
     * message does not pin memory for the lifetime of a connection.
     */
    public static final int RETAIN_LIMIT = 1024 * 1024;

    private static final int MIN_CAPACITY = 4096;
    private static final byte[] EMPTY = new byte[0];

    private byte[] data = EMPTY;
    private int readPos;
    private int writePos;

    public int size() {
        return writePos - readPos;
    }

    public boolean isEmpty() {
        return readPos == writePos;
    }

    public int capacity() {
        return data.length;
    }

    /** The backing array. Readable bytes are {@code [readOffset(), readOffset() + size())}. */
    public byte[] array() {
        return data;
    }

    public int readOffset() {
        return readPos;
    }

    /** Drops {@code n} bytes from the front. */
    public void consume(int n) {
        if (n < 0 || n > size()) {
            throw new IndexOutOfBoundsException("consume " + n + " of " + size());
        }
        readPos += n;
        if (readPos == writePos) {
            readPos = 0;
            writePos = 0;
            if (data.length > RETAIN_LIMIT) {
                data = EMPTY;
            }
        }
    }

    public void append(byte[] src, int offset, int length) {
        if (length == 0) {
            return;
        }
        ensureWritable(length);
        System.arraycopy(src, offset, data, writePos, length);
        writePos += length;
    }

    /** Appends {@code src}'s remaining bytes and advances its position to its limit. */
    public void append(ByteBuffer src) {
        final int length = src.remaining();
        if (length == 0) {
            return;
        }
        ensureWritable(length);
        src.get(data, writePos, length);
        writePos += length;
    }

    /**
     * Reads up to {@code maxBytes} from {@code channel} directly into the queue.
     *
     * @return bytes read, 0 if none were available, or -1 at end of stream
     */
    public int readFrom(ReadableByteChannel channel, int maxBytes) throws IOException {
        ensureWritable(maxBytes);
        final int n = channel.read(ByteBuffer.wrap(data, writePos, maxBytes));
        if (n > 0) {
            writePos += n;
        }
        return n;
    }

    /** Writes up to {@code maxBytes} from the front of the queue and consumes what was written. */
    public int writeTo(WritableByteChannel channel, int maxBytes) throws IOException {
        final int n = channel.write(ByteBuffer.wrap(data, readPos, Math.min(size(), maxBytes)));
        consume(n);
        return n;
    }

    public void clear() {
        readPos = 0;
        writePos = 0;
        if (data.length > RETAIN_LIMIT) {
            data = EMPTY;
        }
    }

    /** Ensures at least {@code n} writable bytes after the readable data. */
    private void ensureWritable(int n) {
        if (data.length - writePos >= n) {
            return;
        }
        final int live = size();
        // Compact in place only when the live data is at most half the capacity;
        // otherwise grow, so repeated compaction stays amortized O(1).
        if (live + n <= data.length && live <= data.length / 2) {
            System.arraycopy(data, readPos, data, 0, live);
        } else {
            final long wanted = Math.max(Math.max((long) live + n, 2L * data.length), MIN_CAPACITY);
            if (wanted > Integer.MAX_VALUE - 8) {
                throw new OutOfMemoryError("ByteQueue capacity overflow");
            }
            final byte[] grown = new byte[(int) wanted];
            System.arraycopy(data, readPos, grown, 0, live);
            data = grown;
        }
        readPos = 0;
        writePos = live;
    }
}
