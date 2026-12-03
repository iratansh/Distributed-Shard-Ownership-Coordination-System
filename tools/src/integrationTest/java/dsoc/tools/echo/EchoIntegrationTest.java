package dsoc.tools.echo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.core.config.HostPort;
import dsoc.core.logging.Logger;
import dsoc.net.connection.CloseReason;
import dsoc.net.connection.Connection;
import dsoc.net.connection.ConnectionOptions;
import dsoc.net.connection.SendResult;
import dsoc.net.tcp.Backoff;
import dsoc.net.tcp.Connector;
import dsoc.net.tcp.Resolver;
import dsoc.net.testing.LoopThread;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * End-to-end tests of the networking layer over real TCP sockets on loopback. The echo server
 * and the client each run on their own event-loop thread.
 */
class EchoIntegrationTest {

    private static final int ECHO = 7;
    private static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();

    /** Client-side state, touched only on the client loop thread. */
    private static final class Client {
        final List<String> received = new ArrayList<>();
        final List<CloseReason> disconnectReasons = new ArrayList<>();
        int connects;
        Connection connection;
    }

    private final LoopThread serverLoop = new LoopThread();
    private final LoopThread clientLoop = new LoopThread();
    private final Client client = new Client();
    private EchoServer server; // Server loop thread only.
    private Resolver resolver; // Client loop thread only.
    private Connector connector; // Client loop thread only.

    @AfterEach
    void tearDown() {
        clientLoop.run(() -> {
            if (connector != null) {
                connector.close();
            }
        });
        if (resolver != null) {
            resolver.close();
        }
        serverLoop.run(() -> {
            if (server != null) {
                server.close();
            }
        });
        clientLoop.close();
        serverLoop.close();
    }

    private static Connector.Options fastReconnect() {
        return new Connector.Options(
                ConnectionOptions.DEFAULTS,
                Duration.ofSeconds(2),
                new Backoff.Options(Duration.ofMillis(10), Duration.ofMillis(100)));
    }

    private static String payload(int index, int size) {
        final StringBuilder out = new StringBuilder(size);
        for (int i = 0; i < size; i++) {
            out.append((char) ('a' + (index * 7 + i) % 26));
        }
        return out.toString();
    }

    private int startServer(ConnectionOptions options, int port) {
        return serverLoop.call(() -> {
            server = new EchoServer(serverLoop.loop(), options, Logger.disabled());
            server.start(new InetSocketAddress(LOOPBACK, port));
            return server.address().orElseThrow().getPort();
        });
    }

    private int startServer() {
        return startServer(ConnectionOptions.DEFAULTS, 0);
    }

    private void startClient(String host, int port, Connector.Options options) {
        clientLoop.run(() -> {
            resolver = new Resolver(clientLoop.loop());
            connector = new Connector(
                    clientLoop.loop(),
                    resolver,
                    new HostPort(host, port),
                    options,
                    new Connector.Callbacks(
                            connection -> {
                                client.connects++;
                                client.connection = connection;
                            },
                            (connection, frame) -> {
                                final byte[] bytes = new byte[frame.payload().remaining()];
                                frame.payload().get(bytes);
                                client.received.add(new String(bytes, StandardCharsets.UTF_8));
                            },
                            (reason, cause) -> {
                                client.disconnectReasons.add(reason);
                                client.connection = null;
                            }),
                    Logger.disabled(),
                    1);
            connector.start();
        });
    }

    private void startClient(int port) {
        startClient(LOOPBACK.getHostAddress(), port, fastReconnect());
    }

    private boolean waitForConnects(int count) {
        return clientLoop.eventually(() -> client.connects >= count);
    }

    /**
     * Sends {@code payloads} on the current client connection and waits until every echo
     * arrives. Returns false if sending failed or echoes are missing or wrong.
     */
    private boolean echoRoundTrip(List<String> payloads) {
        final int before = clientLoop.call(() -> client.received.size());
        final boolean sent = clientLoop.call(() -> {
            if (client.connection == null) {
                return false;
            }
            for (final String p : payloads) {
                if (client.connection.send(ECHO, p.getBytes(StandardCharsets.UTF_8)) != SendResult.QUEUED) {
                    return false;
                }
            }
            return true;
        });
        if (!sent || !clientLoop.eventually(() -> client.received.size() >= before + payloads.size())) {
            return false;
        }
        final List<String> received = clientLoop.call(() -> List.copyOf(client.received));
        return received.subList(before, before + payloads.size()).equals(payloads);
    }

    /** A blocking socket bound to an ephemeral loopback port, used as a peer that never reads. */
    private static ServerSocketChannel silentListener(int receiveBuffer) throws IOException {
        final ServerSocketChannel channel = ServerSocketChannel.open();
        channel.setOption(StandardSocketOptions.SO_RCVBUF, receiveBuffer);
        channel.bind(new InetSocketAddress(LOOPBACK, 0), 16);
        return channel;
    }

    @Test
    void echoesFramesInOrder() {
        startClient(startServer());
        assertTrue(waitForConnects(1));
        final List<String> payloads = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            payloads.add(payload(i, (i * 37) % 4096));
        }
        assertTrue(echoRoundTrip(payloads));
    }

    @Test
    void forcedPartialReadsAndWritesOnBothSides() {
        final int port = startServer(ConnectionOptions.DEFAULTS.withIoChunkLimit(7), 0);
        final Connector.Options options = fastReconnect();
        startClient(LOOPBACK.getHostAddress(), port, new Connector.Options(
                options.connection().withIoChunkLimit(7), options.connectTimeout(), options.backoff()));
        assertTrue(waitForConnects(1));
        final List<String> payloads = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            payloads.add(payload(i, (i * 53) % 2000));
        }
        assertTrue(echoRoundTrip(payloads));
    }

    @Test
    void largeFramesThroughSmallSocketBuffers() {
        // Kernel buffers much smaller than a frame force many partial writes per
        // frame. (Not smaller still: with ~4 KiB windows on both ends, delayed ACKs
        // throttle loopback to ~100 KB/s and the test only measures that.)
        final int port = startServer(ConnectionOptions.DEFAULTS.withSocketBufferSize(32 * 1024), 0);
        final Connector.Options options = fastReconnect();
        startClient(LOOPBACK.getHostAddress(), port, new Connector.Options(
                options.connection().withSocketBufferSize(32 * 1024), options.connectTimeout(), options.backoff()));
        assertTrue(waitForConnects(1));
        final List<String> payloads = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            payloads.add(payload(i, 1024 * 1024 + i));
        }
        assertTrue(echoRoundTrip(payloads));
    }

    @Test
    void resolvesHostNamesThroughResolver() {
        // "localhost" may resolve to several addresses; the server listens on one,
        // so this also checks that every resolved address is tried.
        startClient("localhost", startServer(), fastReconnect());
        assertTrue(waitForConnects(1));
        assertTrue(echoRoundTrip(List.of("hello")));
    }

    @Test
    void reconnectsAfterServerClosesConnection() {
        startClient(startServer());
        assertTrue(waitForConnects(1));
        assertTrue(echoRoundTrip(List.of("before")));

        serverLoop.run(() -> server.closeConnections());

        assertTrue(waitForConnects(2));
        assertEquals(List.of(CloseReason.PEER_CLOSED), clientLoop.call(() -> List.copyOf(client.disconnectReasons)));
        assertTrue(echoRoundTrip(List.of("after")));
    }

    @Test
    void reconnectsAfterServerRestart() {
        final int port = startServer();
        startClient(port);
        assertTrue(waitForConnects(1));

        serverLoop.run(() -> server.close());
        assertTrue(clientLoop.eventually(() -> client.disconnectReasons.size() == 1));
        // With nothing listening, attempts fail and back off.
        assertTrue(clientLoop.eventually(() -> connector.failedAttempts() >= 2));

        assertEquals(port, startServer(ConnectionOptions.DEFAULTS, port));
        assertTrue(waitForConnects(2));
        assertTrue(echoRoundTrip(List.of("back again")));
    }

    @Test
    void retriesWithBackoffWhileNothingListens() throws IOException {
        final int port;
        try (ServerSocketChannel reserved = ServerSocketChannel.open()) {
            // Reserve an ephemeral port, then release it so nothing listens there.
            reserved.bind(new InetSocketAddress(LOOPBACK, 0));
            port = ((InetSocketAddress) reserved.getLocalAddress()).getPort();
        }
        startClient(port);
        assertTrue(clientLoop.eventually(() -> connector.failedAttempts() >= 3));
        assertEquals(0, clientLoop.call(() -> client.connects));
    }

    @Test
    void serverClosesIdleConnections() {
        startClient(startServer(ConnectionOptions.DEFAULTS.withIdleTimeout(Duration.ofMillis(100)), 0));
        assertTrue(waitForConnects(1));
        assertTrue(clientLoop.eventually(() -> !client.disconnectReasons.isEmpty()));
        assertEquals(CloseReason.PEER_CLOSED, clientLoop.call(() -> client.disconnectReasons.getFirst()));
    }

    @Test
    void trafficKeepsConnectionAlivePastIdleTimeout() throws InterruptedException {
        startClient(startServer(ConnectionOptions.DEFAULTS.withIdleTimeout(Duration.ofMillis(300)), 0));
        assertTrue(waitForConnects(1));
        // Send every 50 ms for 1 s, well past the idle timeout.
        for (int i = 0; i < 20; i++) {
            assertTrue(echoRoundTrip(List.of("keepalive")));
            Thread.sleep(50);
        }
        assertTrue(clientLoop.call(() -> client.disconnectReasons.isEmpty()));
    }

    @Test
    void serverDropsClientSendingGarbage() throws IOException {
        final int port = startServer();
        try (SocketChannel raw = SocketChannel.open(new InetSocketAddress(LOOPBACK, port))) {
            raw.write(ByteBuffer.wrap("G".repeat(64).getBytes(StandardCharsets.US_ASCII)));
            raw.socket().setSoTimeout(10_000);
            final int n;
            try {
                n = raw.socket().getInputStream().read();
            } catch (IOException reset) {
                return; // A reset is also acceptable: the server closed with unread data.
            }
            assertEquals(-1, n, "expected end of stream");
        }
    }

    @Test
    void sendReportsBackpressureWhenPeerStopsReading() throws IOException {
        // A peer that completes the handshake (via the kernel backlog) but never
        // accepts or reads. Small buffers make the kernel absorb little data.
        try (ServerSocketChannel sink = silentListener(4096)) {
            final int port = ((InetSocketAddress) sink.getLocalAddress()).getPort();
            final int maxOutbound = 256 * 1024;
            final Connector.Options base = fastReconnect();
            startClient(LOOPBACK.getHostAddress(), port, new Connector.Options(
                    base.connection()
                            .withMaxOutboundBytes(maxOutbound)
                            .withMaxFramePayload(64 * 1024)
                            .withSocketBufferSize(4096),
                    base.connectTimeout(),
                    base.backoff()));
            assertTrue(waitForConnects(1));

            record Outcome(SendResult last, int queued, int outbound, SendResult oversized) {}
            final Outcome outcome = clientLoop.call(() -> {
                final byte[] chunk = new byte[16 * 1024];
                int sent = 0;
                SendResult last = SendResult.QUEUED;
                while (sent < 10_000 && (last = client.connection.send(ECHO, chunk)) == SendResult.QUEUED) {
                    sent++;
                }
                return new Outcome(last, sent, client.connection.outboundBytes(),
                        client.connection.send(ECHO, new byte[64 * 1024 + 1]));
            });
            assertEquals(SendResult.BACKPRESSURE, outcome.last());
            assertTrue(outcome.queued() > 0);
            assertTrue(outcome.outbound() <= maxOutbound);
            assertEquals(SendResult.TOO_LARGE, outcome.oversized());
        }
    }
}
