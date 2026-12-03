package dsoc.tools.echo;

import dsoc.core.config.HostPort;
import dsoc.core.logging.LogLevel;
import dsoc.core.logging.Logger;
import dsoc.core.logging.StderrSink;
import dsoc.net.connection.Connection;
import dsoc.net.connection.ConnectionOptions;
import dsoc.net.connection.SendResult;
import dsoc.net.io.EventLoop;
import dsoc.net.tcp.Connector;
import dsoc.net.tcp.Resolver;
import dsoc.net.tcp.SocketAddresses;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * A demo of the networking layer.
 *
 * <pre>
 *   dsoc-echo server &lt;host:port&gt;
 *   dsoc-echo client &lt;host:port&gt; [frames] [payload_bytes]
 * </pre>
 *
 * The client sends one frame at a time and waits for its echo. This is a functional demo, not a
 * benchmark.
 */
public final class EchoMain {

    private static final int ECHO_MESSAGE = 1;
    private static final String USAGE =
            """
            Usage:
              dsoc-echo server <host:port>
              dsoc-echo client <host:port> [frames=1000] [payload_bytes=64]
            """;

    private EchoMain() {}

    public static void main(String[] args) throws IOException {
        System.exit(run(args));
    }

    static int run(String[] args) throws IOException {
        if (args.length < 2) {
            System.err.print(USAGE);
            return 2;
        }
        final Optional<HostPort> endpoint = HostPort.parse(args[1]);
        if (endpoint.isEmpty()) {
            System.err.println("invalid address: " + args[1]);
            return 2;
        }
        final Logger log = new Logger(new StderrSink(), LogLevel.INFO, "dsoc-echo");

        if (args[0].equals("server") && args.length == 2) {
            return runServer(log, endpoint.get());
        }
        if (args[0].equals("client") && args.length <= 4) {
            try {
                final int frames = args.length > 2 ? Integer.parseInt(args[2]) : 1000;
                final int bytes = args.length > 3 ? Integer.parseInt(args[3]) : 64;
                if (frames > 0 && bytes >= 0) {
                    return runClient(log, endpoint.get(), frames, bytes);
                }
            } catch (NumberFormatException ignored) {
                // Fall through to usage.
            }
        }
        System.err.print(USAGE);
        return 2;
    }

    private static int runServer(Logger log, HostPort listenAt) throws IOException {
        final Optional<InetSocketAddress> address = SocketAddresses.numeric(listenAt.host(), listenAt.port());
        if (address.isEmpty()) {
            log.error("server address must be a numeric IP, got {}", listenAt);
            return 2;
        }
        final CountDownLatch stopped;
        try (EventLoop loop = new EventLoop(log.child("loop"));
                EchoServer server = new EchoServer(loop, ConnectionOptions.DEFAULTS, log.child("server"))) {
            try {
                server.start(address.get());
            } catch (IOException e) {
                log.error("listen on {} failed: {}", listenAt, e.getMessage());
                return 1;
            }
            log.info("echo server listening on {}", SocketAddresses.format(server.address().orElseThrow()));
            stopped = stopOnShutdown(loop);
            loop.run();
            log.info("stopping; echoed {} frames", server.framesEchoed());
        }
        stopped.countDown();
        return 0;
    }

    private static int runClient(Logger log, HostPort target, int frames, int payloadBytes) throws IOException {
        final byte[] payload = new byte[payloadBytes];
        Arrays.fill(payload, (byte) 'x');
        final int[] received = new int[1];
        final long started = System.nanoTime();

        try (EventLoop loop = new EventLoop(log.child("loop"));
                Resolver resolver = new Resolver(loop)) {
            final Connector connector = new Connector(
                    loop,
                    resolver,
                    target,
                    Connector.Options.DEFAULTS,
                    new Connector.Callbacks(
                            connection -> {
                                log.info("connected to {}", connection.peer());
                                sendNext(log, loop, connection, payload);
                            },
                            (connection, frame) -> {
                                if (frame.payload().remaining() != payload.length) {
                                    log.error("echo has wrong size {}", frame.payload().remaining());
                                    loop.stop();
                                    return;
                                }
                                if (++received[0] == frames) {
                                    loop.stop();
                                    return;
                                }
                                sendNext(log, loop, connection, payload);
                            },
                            (reason, cause) -> log.warn("disconnected: {}; reconnecting", reason)),
                    log.child("connector"),
                    ProcessHandle.current().pid());
            final CountDownLatch stopped = stopOnShutdown(loop);
            connector.start();
            loop.run();
            connector.close();
            stopped.countDown();
        }

        final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        log.info("received {}/{} echoes of {} bytes in {} ms", received[0], frames, payloadBytes, elapsedMs);
        return received[0] == frames ? 0 : 1;
    }

    private static void sendNext(Logger log, EventLoop loop, Connection connection, byte[] payload) {
        if (connection.send(ECHO_MESSAGE, payload) != SendResult.QUEUED) {
            log.error("send failed");
            loop.stop();
        }
    }

    /**
     * Stops the loop on SIGINT/SIGTERM and lets main finish cleanly before the JVM exits. The
     * returned latch must be counted down once the loop has shut down.
     */
    private static CountDownLatch stopOnShutdown(EventLoop loop) {
        final CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().unstarted(() -> {
            loop.stop();
            try {
                stopped.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
        return stopped;
    }
}
