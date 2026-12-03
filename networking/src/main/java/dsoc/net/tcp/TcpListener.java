package dsoc.net.tcp;

import dsoc.core.logging.Logger;
import dsoc.net.io.EventLoop;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.channels.SelectionKey;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.Optional;

/** A nonblocking TCP listening socket driven by an {@link EventLoop}. Loop-thread only. */
public final class TcpListener implements AutoCloseable {

    /** Receives each accepted socket. May close the listener. */
    @FunctionalInterface
    public interface AcceptHandler {
        void onAccept(SocketChannel channel);
    }

    private static final int MAX_ACCEPTS_PER_EVENT = 64;
    // How long to stop accepting after an accept error such as running out of
    // file descriptors. Level-triggered readiness would otherwise spin.
    private static final Duration ACCEPT_PAUSE = Duration.ofMillis(100);

    private final EventLoop loop;
    private final Logger log;
    private ServerSocketChannel server;
    private EventLoop.Watch watch;
    private EventLoop.Timer resumeTimer;
    private AcceptHandler handler;

    public TcpListener(EventLoop loop, Logger log) {
        this.loop = loop;
        this.log = log;
    }

    /** Binds (with SO_REUSEADDR) and starts accepting. Port 0 picks an ephemeral port. */
    public void listen(InetSocketAddress address, AcceptHandler onAccept) throws IOException {
        listen(address, onAccept, 0);
    }

    /** As {@link #listen(InetSocketAddress, AcceptHandler)}; backlog 0 means the system default. */
    public void listen(InetSocketAddress address, AcceptHandler onAccept, int backlog)
            throws IOException {
        loop.checkInLoopThread();
        close();
        final ServerSocketChannel channel = ServerSocketChannel.open();
        try {
            channel.setOption(StandardSocketOptions.SO_REUSEADDR, true);
            channel.bind(address, backlog);
            channel.configureBlocking(false);
            watch = loop.watch(channel, SelectionKey.OP_ACCEPT, ops -> acceptPending());
        } catch (IOException e) {
            channel.close();
            throw e;
        }
        server = channel;
        handler = onAccept;
    }

    public boolean isListening() {
        return server != null;
    }

    public Optional<InetSocketAddress> localAddress() {
        if (server == null) {
            return Optional.empty();
        }
        try {
            return Optional.of((InetSocketAddress) server.getLocalAddress());
        } catch (IOException e) {
            return Optional.empty();
        }
    }

    @Override
    public void close() {
        loop.checkInLoopThread();
        if (resumeTimer != null) {
            resumeTimer.cancel();
            resumeTimer = null;
        }
        if (watch != null) {
            watch.cancel();
            watch = null;
        }
        if (server != null) {
            try {
                server.close();
            } catch (IOException ignored) {
                // Nothing useful to do.
            }
            server = null;
        }
    }

    private void acceptPending() {
        for (int i = 0; i < MAX_ACCEPTS_PER_EVENT && server != null; i++) {
            final SocketChannel client;
            try {
                client = server.accept();
            } catch (IOException e) {
                log.warn("accept failed: {}; pausing for {} ms", e.getMessage(), ACCEPT_PAUSE.toMillis());
                pauseAccepting();
                return;
            }
            if (client == null) {
                return; // No more pending connections.
            }
            handler.onAccept(client);
        }
    }

    private void pauseAccepting() {
        watch.setInterest(0);
        resumeTimer = loop.runAfter(ACCEPT_PAUSE, () -> {
            resumeTimer = null;
            if (watch != null) {
                watch.setInterest(SelectionKey.OP_ACCEPT);
            }
        });
    }
}
