package dsoc.net.tcp;

import dsoc.core.config.HostPort;
import dsoc.core.logging.Logger;
import dsoc.net.connection.CloseReason;
import dsoc.net.connection.Connection;
import dsoc.net.connection.ConnectionOptions;
import dsoc.net.io.EventLoop;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Maintains one outbound connection to a target, reconnecting with exponential backoff whenever
 * it fails or closes.
 *
 * <p>Each attempt resolves the target (numeric addresses directly, host names through the {@link
 * Resolver}, so DNS changes are picked up on reconnect), then tries every resolved address in
 * order before backing off. The backoff is reset when a connection is established.
 *
 * <p>Loop-thread only.
 */
public final class Connector implements AutoCloseable {

    @FunctionalInterface
    public interface ConnectedHandler {
        void onConnected(Connection connection);
    }

    @FunctionalInterface
    public interface DisconnectedHandler {
        /**
         * The current connection closed. A reconnect is scheduled after this returns unless
         * {@link #stop()} was called. Not called for closes caused by stop().
         */
        void onDisconnected(CloseReason reason, Throwable cause);
    }

    public record Callbacks(
            ConnectedHandler onConnected, Connection.FrameHandler onFrame, DisconnectedHandler onDisconnected) {}

    /**
     * Connector settings.
     *
     * @param connectTimeout per-address limit on how long a TCP handshake may take
     */
    public record Options(ConnectionOptions connection, Duration connectTimeout, Backoff.Options backoff) {
        public static final Options DEFAULTS =
                new Options(ConnectionOptions.DEFAULTS, Duration.ofSeconds(2), Backoff.Options.DEFAULTS);
    }

    private enum State {
        STOPPED,
        RESOLVING,
        CONNECTING,
        CONNECTED,
        BACKING_OFF,
    }

    private final EventLoop loop;
    private final Resolver resolver;
    private final HostPort target;
    private final Options options;
    private final Callbacks callbacks;
    private final Logger log;
    private final Backoff backoff;

    private State state = State.STOPPED;
    // Incremented by every resolution request and by stop(), so a late resolver
    // result for an abandoned attempt is ignored.
    private long generation;

    private List<InetSocketAddress> addresses = List.of();
    private int nextAddress;
    private Throwable lastError;

    private SocketChannel pendingChannel;
    private InetSocketAddress pendingAddress;
    private EventLoop.Watch pendingWatch;
    private EventLoop.Timer connectTimer;
    private EventLoop.Timer retryTimer;

    private Connection connection;
    private long failedAttempts;

    public Connector(
            EventLoop loop,
            Resolver resolver,
            HostPort target,
            Options options,
            Callbacks callbacks,
            Logger log,
            long seed) {
        this.loop = loop;
        this.resolver = resolver;
        this.target = target;
        this.options = options;
        this.callbacks = callbacks;
        this.log = log;
        this.backoff = new Backoff(options.backoff(), seed);
    }

    public void start() {
        loop.checkInLoopThread();
        if (state == State.STOPPED) {
            beginAttempt();
        }
    }

    /** Cancels any attempt in progress and closes the current connection. */
    public void stop() {
        loop.checkInLoopThread();
        if (state == State.STOPPED) {
            return;
        }
        state = State.STOPPED;
        generation++;
        abandonPending(true);
        if (retryTimer != null) {
            retryTimer.cancel();
            retryTimer = null;
        }
        if (connection != null) {
            // Its close callback is posted; onConnectionClosed ignores it because
            // the connection is no longer current.
            final Connection current = connection;
            connection = null;
            current.close();
        }
        backoff.reset();
    }

    @Override
    public void close() {
        stop();
    }

    /** The established connection, or null. */
    public Connection connection() {
        return connection;
    }

    public HostPort target() {
        return target;
    }

    /** Attempts that ended without a connection (every address failed). */
    public long failedAttempts() {
        return failedAttempts;
    }

    private void beginAttempt() {
        state = State.RESOLVING;
        addresses = List.of();
        nextAddress = 0;
        lastError = null;

        final var numeric = SocketAddresses.numeric(target.host(), target.port());
        if (numeric.isPresent()) {
            addresses = List.of(numeric.get());
            tryNextAddress();
            return;
        }
        final long attempt = ++generation;
        resolver.resolve(target, (resolved, error) -> {
            if (attempt == generation && state == State.RESOLVING) {
                onResolved(resolved, error);
            }
        });
    }

    private void onResolved(List<InetSocketAddress> resolved, IOException error) {
        if (error != null) {
            lastError = error;
            log.debug("resolving {} failed: {}", target, error.getMessage());
            attemptFailed();
            return;
        }
        addresses = new ArrayList<>(resolved);
        nextAddress = 0;
        tryNextAddress();
    }

    private void tryNextAddress() {
        while (nextAddress < addresses.size()) {
            final InetSocketAddress address = addresses.get(nextAddress++);
            SocketChannel channel = null;
            try {
                channel = SocketChannel.open();
                channel.configureBlocking(false);
                final boolean connected = channel.connect(address);
                // Completion is reported as OP_CONNECT; an immediate success as
                // writability. Either way it is handled from the loop, so
                // onConnected never runs inside start().
                pendingWatch = loop.watch(
                        channel, connected ? SelectionKey.OP_WRITE : SelectionKey.OP_CONNECT, ops -> onConnectReady());
            } catch (IOException e) {
                lastError = e;
                closeQuietly(channel);
                continue;
            }
            state = State.CONNECTING;
            pendingChannel = channel;
            pendingAddress = address;
            connectTimer = loop.runAfter(options.connectTimeout(), () -> {
                connectTimer = null;
                abandonPending(true);
                lastError = new SocketTimeoutException("connect timed out");
                tryNextAddress();
            });
            return;
        }
        attemptFailed();
    }

    private void onConnectReady() {
        final SocketChannel channel = pendingChannel;
        final InetSocketAddress address = pendingAddress;
        // Keep the channel and its registration: the Connection re-targets the
        // live registration (see EventLoop.watch).
        abandonPending(false);
        try {
            if (!channel.finishConnect()) {
                throw new ConnectException("connect still pending after readiness");
            }
            // Connecting to a local port with nothing listening can, rarely,
            // produce a TCP self-connection. Treat it as refused.
            if (channel.getLocalAddress().equals(channel.getRemoteAddress())) {
                throw new ConnectException("self-connection");
            }
        } catch (IOException e) {
            log.debug("connect to {} ({}) failed: {}", target, SocketAddresses.format(address), e.getMessage());
            lastError = e;
            closeQuietly(channel);
            tryNextAddress();
            return;
        }

        state = State.CONNECTED;
        backoff.reset();
        log.debug("connected to {} ({})", target, SocketAddresses.format(address));
        connection = Connection.open(
                loop,
                channel,
                options.connection(),
                new Connection.Callbacks(callbacks.onFrame(), this::onConnectionClosed),
                log);
        if (callbacks.onConnected() != null) {
            callbacks.onConnected().onConnected(connection);
        }
    }

    /**
     * Clears the pending connect. With {@code closeChannel}, also cancels the watch and closes the
     * socket; otherwise ownership of both passes to the caller.
     */
    private void abandonPending(boolean closeChannel) {
        if (connectTimer != null) {
            connectTimer.cancel();
            connectTimer = null;
        }
        if (closeChannel) {
            if (pendingWatch != null) {
                pendingWatch.cancel();
            }
            closeQuietly(pendingChannel);
        }
        pendingWatch = null;
        pendingChannel = null;
        pendingAddress = null;
    }

    private void attemptFailed() {
        failedAttempts++;
        log.debug("connect attempt to {} failed: {}", target, lastError != null ? lastError.getMessage() : "unknown");
        scheduleRetry();
    }

    private void scheduleRetry() {
        state = State.BACKING_OFF;
        retryTimer = loop.runAfter(backoff.next(), () -> {
            retryTimer = null;
            beginAttempt();
        });
    }

    private void onConnectionClosed(Connection closed, CloseReason reason, Throwable cause) {
        if (state != State.CONNECTED || closed != connection) {
            return; // Closed by stop(), or a stale connection.
        }
        connection = null;
        state = State.BACKING_OFF;
        log.debug("connection to {} lost: {}", target, reason);
        if (callbacks.onDisconnected() != null) {
            callbacks.onDisconnected().onDisconnected(reason, cause);
        }
        // The callback may have called stop() (and possibly start() again).
        if (state == State.BACKING_OFF && retryTimer == null) {
            scheduleRetry();
        }
    }

    private static void closeQuietly(SocketChannel channel) {
        if (channel != null) {
            try {
                channel.close();
            } catch (IOException ignored) {
                // Nothing useful to do.
            }
        }
    }
}
