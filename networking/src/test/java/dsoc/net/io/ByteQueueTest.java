package dsoc.net.io;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class ByteQueueTest {

    private static void append(ByteQueue queue, String text) {
        final byte[] bytes = text.getBytes(StandardCharsets.US_ASCII);
        queue.append(bytes, 0, bytes.length);
    }

    private static String contents(ByteQueue queue) {
        return new String(queue.array(), queue.readOffset(), queue.size(), StandardCharsets.US_ASCII);
    }

    @Test
    void startsEmpty() {
        final ByteQueue queue = new ByteQueue();
        assertTrue(queue.isEmpty());
        assertEquals(0, queue.size());
        assertEquals(0, queue.capacity());
    }

    @Test
    void appendAndConsumeAreFifo() {
        final ByteQueue queue = new ByteQueue();
        append(queue, "hello ");
        append(queue, "world");
        assertEquals("hello world", contents(queue));
        queue.consume(6);
        assertEquals("world", contents(queue));
        queue.consume(5);
        assertTrue(queue.isEmpty());
    }

    @Test
    void appendFromByteBufferAdvancesItsPosition() {
        final ByteQueue queue = new ByteQueue();
        final ByteBuffer src = ByteBuffer.wrap("abcdef".getBytes(StandardCharsets.US_ASCII), 2, 3);
        queue.append(src);
        assertEquals("cde", contents(queue));
        assertEquals(0, src.remaining());
    }

    @Test
    void compactionPreservesUnreadData() {
        final ByteQueue queue = new ByteQueue();
        append(queue, "a".repeat(3000));
        final int capacity = queue.capacity();
        queue.consume(2990); // 10 bytes live at the end of the storage.

        final String second = "b".repeat(capacity - 100);
        append(queue, second); // Fits after compaction without growing.
        assertEquals(capacity, queue.capacity());
        assertEquals("a".repeat(10) + second, contents(queue));
    }

    @Test
    void growsWhenLiveDataIsLarge() {
        final ByteQueue queue = new ByteQueue();
        final String data = "x".repeat(10_000);
        append(queue, data);
        append(queue, data);
        assertEquals(20_000, queue.size());
        assertEquals(data + data, contents(queue));
    }

    @Test
    void releasesLargeStorageWhenDrained() {
        final ByteQueue queue = new ByteQueue();
        append(queue, "x".repeat(ByteQueue.RETAIN_LIMIT + 1));
        assertTrue(queue.capacity() > ByteQueue.RETAIN_LIMIT);
        queue.consume(queue.size());
        assertEquals(0, queue.capacity());
    }

    @Test
    void keepsSmallStorageWhenDrained() {
        final ByteQueue queue = new ByteQueue();
        append(queue, "abc");
        final int capacity = queue.capacity();
        queue.consume(3);
        assertEquals(capacity, queue.capacity());
    }
}
