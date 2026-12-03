package dsoc.net.connection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.core.logging.Logger;
import dsoc.net.protocol.FrameFormat;
import dsoc.net.testing.LoopThread;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Connection behaviour over one loopback TCP socket pair. The test drives the far end ({@code
 * peer}) directly with blocking I/O.
 */
class ConnectionTest {

    /** Loop-thread state. */
    private static final class State {
        final List<String> frames = new ArrayList<>();
        int closeCalls;
        CloseReason closeReason;
        Connection connection;
    }

    private final State state = new State();
    private LoopThread loop;
    private SocketChannel local;
    private SocketChannel peer;

    @BeforeEach
    void connectPair() throws IOException {
        loop = new LoopThread();
        try (ServerSocketChannel server = ServerSocketChannel.open()) {
            server.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
            peer = SocketChannel.open(server.getLocalAddress());
            local = server.accept();
        }
    }

    @AfterEach
    void tearDown() throws IOException {
        loop.run(() -> {
            if (state.connection != null) {
                state.connection.close();
            }
        });
        loop.close();
        peer.close();
    }

    private static byte[] encode(int type, String payload) {
        final byte[] body = payload.getBytes(StandardCharsets.UTF_8);
        final byte[] frame = new byte[FrameFormat.HEADER_SIZE + body.length];
        FrameFormat.encodeHeader(frame, 0, type, body.length);
        System.arraycopy(body, 0, frame, FrameFormat.HEADER_SIZE, body.length);
        return frame;
    }

    private void writeToPeer(byte[] bytes) throws IOException {
        final ByteBuffer buffer = ByteBuffer.wrap(bytes);
        while (buffer.hasRemaining()) {
            peer.write(buffer);
        }
    }

    private void open(ConnectionOptions options) {
        open(options, (connection, frame) -> {
            final byte[] bytes = new byte[frame.payload().remaining()];
            frame.payload().get(bytes);
            state.frames.add(new String(bytes, StandardCharsets.UTF_8));
        });
    }

    private void open(ConnectionOptions options, Connection.FrameHandler onFrame) {
        loop.run(() -> state.connection = Connection.open(
                loop.loop(),
                local,
                options,
                new Connection.Callbacks(onFrame, (connection, reason, cause) -> {
                    state.closeCalls++;
                    state.closeReason = reason;
                }),
                Logger.disabled()));
    }

    private void awaitClose(CloseReason expected) {
        assertTrue(loop.eventually(() -> state.closeCalls == 1));
        assertEquals(expected, loop.call(() -> state.closeReason));
    }

    @Test
    void deliversFramesWrittenByPeer() throws IOException {
        open(ConnectionOptions.DEFAULTS);
        writeToPeer(encode(1, "first"));
        writeToPeer(encode(1, "second"));
        assertTrue(loop.eventually(() -> state.frames.size() == 2));
        assertEquals(List.of("first", "second"), loop.call(() -> List.copyOf(state.frames)));
    }

    @Test
    void sendWritesFramesToPeerWithoutMovingCallerBuffer() throws IOException {
        open(ConnectionOptions.DEFAULTS);
        final ByteBuffer payload = ByteBuffer.wrap("ping".getBytes(StandardCharsets.UTF_8));
        assertEquals(SendResult.QUEUED, loop.call(() -> state.connection.send(3, payload)));
        assertEquals(0, payload.position());

        final byte[] expected = encode(3, "ping");
        final ByteBuffer received = ByteBuffer.allocate(expected.length);
        while (received.hasRemaining()) {
            peer.read(received);
        }
        assertEquals(ByteBuffer.wrap(expected), received.flip());
    }

    @Test
    void localCloseNotifiesOnceAndAsynchronously() {
        open(ConnectionOptions.DEFAULTS);
        final int callsInsideClose = loop.call(() -> {
            state.connection.close();
            state.connection.close(); // Idempotent.
            return state.closeCalls;
        });
        assertEquals(0, callsInsideClose);
        awaitClose(CloseReason.LOCAL);
        assertEquals(SendResult.CLOSED, loop.call(() -> state.connection.send(1, new byte[0])));
    }

    @Test
    void detectsPeerClose() throws IOException {
        open(ConnectionOptions.DEFAULTS);
        peer.close();
        awaitClose(CloseReason.PEER_CLOSED);
    }

    @Test
    void closesOnMalformedFrame() throws IOException {
        open(ConnectionOptions.DEFAULTS);
        writeToPeer(new byte[FrameFormat.HEADER_SIZE]);
        awaitClose(CloseReason.PROTOCOL_ERROR);
    }

    @Test
    void closesOnOversizedFrame() throws IOException {
        open(ConnectionOptions.DEFAULTS.withMaxFramePayload(8));
        writeToPeer(encode(1, "123456789"));
        awaitClose(CloseReason.PROTOCOL_ERROR);
    }

    @Test
    void sendRejectsOversizedPayload() {
        open(ConnectionOptions.DEFAULTS.withMaxFramePayload(8));
        assertEquals(SendResult.TOO_LARGE,
                loop.call(() -> state.connection.send(1, "123456789".getBytes(StandardCharsets.UTF_8))));
    }

    @Test
    void frameCallbackMayCloseConnection() throws IOException {
        final int[] framesSeen = new int[1]; // Loop thread only.
        open(ConnectionOptions.DEFAULTS, (connection, frame) -> {
            framesSeen[0]++;
            connection.close();
        });
        final ByteArrayOutputStream two = new ByteArrayOutputStream();
        two.writeBytes(encode(1, "a"));
        two.writeBytes(encode(1, "b"));
        writeToPeer(two.toByteArray());

        awaitClose(CloseReason.LOCAL);
        assertEquals(1, loop.call(() -> framesSeen[0]));
    }

    @Test
    void idleTimeoutClosesQuietConnection() {
        open(ConnectionOptions.DEFAULTS.withIdleTimeout(Duration.ofMillis(50)));
        awaitClose(CloseReason.IDLE_TIMEOUT);
    }

    @Test
    void forcedPartialReadsStillDecodeFrames() throws IOException {
        open(ConnectionOptions.DEFAULTS.withIoChunkLimit(3));
        final ByteArrayOutputStream stream = new ByteArrayOutputStream();
        for (int i = 0; i < 50; i++) {
            stream.writeBytes(encode(1, "z".repeat(i)));
        }
        writeToPeer(stream.toByteArray());
        assertTrue(loop.eventually(() -> state.frames.size() == 50));
        final List<String> frames = loop.call(() -> List.copyOf(state.frames));
        for (int i = 0; i < frames.size(); i++) {
            assertEquals("z".repeat(i), frames.get(i));
        }
    }

    @Test
    void methodsRejectCallsFromOtherThreads() {
        open(ConnectionOptions.DEFAULTS);
        final Connection connection = loop.call(() -> state.connection);
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalStateException.class, () -> connection.send(1, new byte[0]));
    }
}
