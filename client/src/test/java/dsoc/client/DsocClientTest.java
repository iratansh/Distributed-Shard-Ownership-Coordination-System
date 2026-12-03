package dsoc.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.MessageLite;
import dsoc.net.protocol.Frame;
import dsoc.net.protocol.FrameDecoder;
import dsoc.net.protocol.FrameFormat;
import dsoc.net.protocol.FrameFormatException;
import dsoc.protocol.client.v1.Error;
import dsoc.protocol.client.v1.HelloReply;
import dsoc.protocol.client.v1.MessageType;
import dsoc.protocol.client.v1.Request;
import dsoc.protocol.client.v1.Response;
import dsoc.protocol.client.v1.SessionOpenedResult;
import dsoc.protocol.client.v1.Welcome;
import dsoc.protocol.client.v1.WriteResult;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** The client's retry rules, against scripted fake nodes. */
class DsocClientTest {

    private static final DsocClient.Options FAST = new DsocClient.Options(
            Duration.ofMillis(500), Duration.ofMillis(500), Duration.ofSeconds(3), Duration.ofSeconds(30));

    private final List<FakeNode> fakes = new CopyOnWriteArrayList<>();

    @AfterEach
    void stopFakes() throws IOException {
        for (final FakeNode fake : fakes) {
            fake.close();
        }
    }

    /** Answers {@code OpenSession} with session 7, and everything else with {@code script}. */
    private FakeNode fake(long nodeId, Function<Request, Response.Builder> script) throws IOException {
        final FakeNode fake = new FakeNode(nodeId, request -> request.hasOpenSession()
                ? Response.newBuilder().setSessionOpened(SessionOpenedResult.newBuilder().setSessionId(7).setTimeoutMs(30_000))
                : script.apply(request));
        fakes.add(fake);
        return fake;
    }

    private static Response.Builder written(long revision) {
        return Response.newBuilder().setWrite(WriteResult.newBuilder().setRevision(revision));
    }

    private static Response.Builder error(Error.Code code, long leaderHint) {
        return Response.newBuilder().setError(Error.newBuilder().setCode(code).setLeaderHint(leaderHint));
    }

    @Test
    void aCommandWhoseResponseIsLostIsResentWithTheSameSequence() throws Exception {
        final int[] writes = {0};
        final FakeNode node = fake(1, request -> ++writes[0] == 1 ? null : written(42)); // Drop the first.
        try (DsocClient client = new DsocClient("c", Map.of(1L, node.address()), FAST)) {
            assertEquals(42, client.write("k", "v"));
        }
        final List<Request> sent = node.requests().stream().filter(Request::hasWrite).toList();
        assertEquals(2, sent.size());
        assertEquals(sent.get(0).getSessionId(), sent.get(1).getSessionId());
        assertEquals(7, sent.get(0).getSessionId());
        assertEquals(1, sent.get(0).getSequence());
        assertEquals(1, sent.get(1).getSequence(), "the retry reuses the sequence");
    }

    @Test
    void followsTheLeaderHintAndNumbersCommandsInOrder() throws Exception {
        // A follower redirects everything, opening sessions included.
        final FakeNode follower = new FakeNode(1, request -> error(Error.Code.NOT_LEADER, 2));
        fakes.add(follower);
        final FakeNode leader = fake(2, request -> written(100 + request.getSequence()));
        try (DsocClient client = new DsocClient("c", Map.of(1L, follower.address(), 2L, leader.address()), FAST)) {
            assertEquals(101, client.write("k", "a"));
            assertEquals(2, client.connectedNode());
            assertEquals(102, client.write("k", "b"));
        }
        assertTrue(leader.requests().stream().anyMatch(Request::hasOpenSession));
    }

    @Test
    void failuresSayWhetherTheCommandMayHaveBeenApplied() throws Exception {
        // Every attempt is answered UNAVAILABLE: the write was sent, so its outcome is unknown.
        final FakeNode unavailable = fake(1, request -> error(Error.Code.UNAVAILABLE, 0));
        try (DsocClient client = new DsocClient("c", Map.of(1L, unavailable.address()), FAST)) {
            final DsocException timedOut = assertThrows(DsocException.class, () -> client.write("k", "v"));
            assertEquals(Error.Code.UNAVAILABLE, timedOut.code());
            assertTrue(timedOut.mayHaveBeenApplied());
        }

        // A read that times out had no effect.
        try (DsocClient client = new DsocClient("c", Map.of(1L, unavailable.address()), FAST)) {
            assertFalse(assertThrows(DsocException.class, () -> client.read("k")).mayHaveBeenApplied());
        }

        final FakeNode invalid = fake(3, request -> error(Error.Code.INVALID_ARGUMENT, 0));
        try (DsocClient client = new DsocClient("c", Map.of(3L, invalid.address()), FAST)) {
            assertFalse(assertThrows(DsocException.class, () -> client.write("", "v")).mayHaveBeenApplied());
        }
    }

    @Test
    void anExpiredSessionIsReplacedForTheNextCommand() throws Exception {
        final int[] writes = {0};
        final FakeNode node = fake(1, request -> ++writes[0] == 1 ? error(Error.Code.UNKNOWN_SESSION, 0) : written(9));
        try (DsocClient client = new DsocClient("c", Map.of(1L, node.address()), FAST)) {
            final DsocException expired = assertThrows(DsocException.class, () -> client.write("k", "v"));
            assertEquals(Error.Code.UNKNOWN_SESSION, expired.code());
            assertFalse(expired.mayHaveBeenApplied(), "the only attempt was rejected");
            assertEquals(0, client.sessionId());
            assertEquals(9, client.write("k", "v"));
        }
        assertEquals(2, node.requests().stream().filter(Request::hasOpenSession).count());
    }

    @Test
    void aNodeOfAnotherClusterIsNotRetried() throws Exception {
        final FakeNode stranger = new FakeNode(1, request -> written(1)) {
            @Override
            HelloReply.Builder welcome() {
                return HelloReply.newBuilder().setError(Error.newBuilder().setCode(Error.Code.WRONG_CLUSTER));
            }
        };
        fakes.add(stranger);
        try (DsocClient client = new DsocClient("c", Map.of(1L, stranger.address()), FAST)) {
            assertEquals(Error.Code.WRONG_CLUSTER, assertThrows(DsocException.class, () -> client.read("k")).code());
        }
    }

    /**
     * A fake node: answers the handshake, then each request with {@code script}. A {@code null}
     * answer drops the request and closes the connection, like a node that crashed mid-request.
     */
    private static class FakeNode implements AutoCloseable {
        private final long nodeId;
        private final Function<Request, Response.Builder> script;
        private final ServerSocket server;
        private final List<Request> requests = new CopyOnWriteArrayList<>();
        private final Thread thread;

        FakeNode(long nodeId, Function<Request, Response.Builder> script) throws IOException {
            this.nodeId = nodeId;
            this.script = script;
            this.server = new ServerSocket(0, 10, InetAddress.getLoopbackAddress());
            this.thread = Thread.ofPlatform().daemon().start(this::serve);
        }

        InetSocketAddress address() {
            return new InetSocketAddress(server.getInetAddress(), server.getLocalPort());
        }

        List<Request> requests() {
            return List.copyOf(requests);
        }

        HelloReply.Builder welcome() {
            return HelloReply.newBuilder().setWelcome(Welcome.newBuilder().setProtocolVersion(1).setNodeId(nodeId));
        }

        private void serve() {
            while (!server.isClosed()) {
                try (Socket socket = server.accept()) {
                    final InputStream in = socket.getInputStream();
                    final OutputStream out = socket.getOutputStream();
                    final FrameDecoder decoder = new FrameDecoder();
                    read(in, decoder); // The handshake: any hello is accepted.
                    write(out, MessageType.HELLO_REPLY, welcome().build());
                    while (true) {
                        final Request request = Request.parseFrom(read(in, decoder).payload());
                        requests.add(request);
                        final Response.Builder response = script.apply(request);
                        if (response == null) {
                            break; // Drop it and close the connection.
                        }
                        write(out, MessageType.RESPONSE, response.setRequestId(request.getRequestId()).build());
                    }
                } catch (IOException | FrameFormatException e) {
                    // Connection over; accept the next one.
                }
            }
        }

        private static Frame read(InputStream in, FrameDecoder decoder) throws IOException, FrameFormatException {
            final byte[] buffer = new byte[4096];
            while (true) {
                final Frame frame = decoder.next();
                if (frame != null) {
                    return frame;
                }
                final int n = in.read(buffer);
                if (n < 0) {
                    throw new IOException("closed");
                }
                decoder.append(buffer, 0, n);
            }
        }

        private static void write(OutputStream out, MessageType type, MessageLite message) throws IOException {
            final byte[] payload = message.toByteArray();
            final byte[] frame = new byte[FrameFormat.HEADER_SIZE + payload.length];
            FrameFormat.encodeHeader(frame, 0, type.getNumber(), payload.length);
            System.arraycopy(payload, 0, frame, FrameFormat.HEADER_SIZE, payload.length);
            out.write(frame);
            out.flush();
        }

        @Override
        public void close() throws IOException {
            server.close();
            try {
                thread.join(2_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
