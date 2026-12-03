package dsoc.net.tcp;

import dsoc.core.config.HostPort;
import dsoc.net.io.EventLoop;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Resolves host names on a dedicated worker thread, so DNS lookups never block an event loop.
 * Results are delivered on the loop thread.
 *
 * <p>Lookups go through {@link InetAddress#getAllByName}, so the JVM's DNS cache applies
 * (networkaddress.cache.ttl, 30 s by default).
 *
 * <p>Close before closing the loop. Closing drops queued lookups (their callbacks never run) and
 * waits briefly for an in-progress lookup.
 */
public final class Resolver implements AutoCloseable {

    @FunctionalInterface
    public interface Callback {
        /** Exactly one of {@code addresses} (non-empty) and {@code error} is meaningful. */
        void onResolved(List<InetSocketAddress> addresses, IOException error);
    }

    private final EventLoop loop;
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(Thread.ofPlatform().name("dsoc-resolver").daemon().factory());

    public Resolver(EventLoop loop) {
        this.loop = loop;
    }

    /** Resolves {@code target}. Blocks; never call it on an event-loop thread. */
    public static List<InetSocketAddress> resolveBlocking(HostPort target) throws UnknownHostException {
        final List<InetSocketAddress> addresses = new ArrayList<>();
        for (final InetAddress address : InetAddress.getAllByName(target.host())) {
            addresses.add(new InetSocketAddress(address, target.port()));
        }
        return addresses;
    }

    /** Thread-safe. {@code callback} runs on the loop thread. */
    public void resolve(HostPort target, Callback callback) {
        try {
            worker.execute(() -> {
                List<InetSocketAddress> addresses = List.of();
                IOException error = null;
                try {
                    addresses = resolveBlocking(target);
                    if (addresses.isEmpty()) {
                        error = new UnknownHostException(target.host() + ": no addresses");
                    }
                } catch (UnknownHostException e) {
                    error = e;
                }
                final List<InetSocketAddress> result = addresses;
                final IOException failure = error;
                loop.post(() -> callback.onResolved(result, failure));
            });
        } catch (RejectedExecutionException closed) {
            loop.post(() -> callback.onResolved(List.of(), new IOException("resolver closed")));
        }
    }

    @Override
    public void close() {
        worker.shutdownNow();
        try {
            worker.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
