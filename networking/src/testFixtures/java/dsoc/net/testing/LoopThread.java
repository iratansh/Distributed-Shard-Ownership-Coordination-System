package dsoc.net.testing;

import dsoc.core.logging.Logger;
import dsoc.net.io.EventLoop;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

/**
 * Runs an {@link EventLoop} on a background thread for tests.
 *
 * <p>Everything that touches loop-owned objects (creating, using, closing them) should go through
 * {@link #call} or {@link #run}, which execute on the loop thread and wait for the result.
 */
public final class LoopThread implements AutoCloseable {

    @FunctionalInterface
    public interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(30);

    private final EventLoop loop;
    private final Thread thread;
    private volatile Throwable crash;

    public LoopThread() {
        try {
            loop = new EventLoop(Logger.disabled());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        final EventLoop runLoop = loop;
        thread = Thread.ofPlatform().name("test-event-loop").unstarted(runLoop::run);
        thread.setUncaughtExceptionHandler((t, e) -> crash = e);
        thread.start();
    }

    public EventLoop loop() {
        return loop;
    }

    /** Runs {@code fn} on the loop thread and returns its result; exceptions are rethrown here. */
    public <T> T call(Callable<T> fn) {
        if (crash != null) {
            throw new AssertionError("event loop thread crashed", crash);
        }
        final CompletableFuture<T> result = new CompletableFuture<>();
        loop.post(() -> {
            try {
                result.complete(fn.call());
            } catch (Throwable e) {
                result.completeExceptionally(e);
            }
        });
        try {
            return result.get(CALL_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (e.getCause() instanceof Error error) {
                throw error;
            }
            throw new AssertionError("call failed", e.getCause());
        } catch (TimeoutException e) {
            throw new AssertionError("loop did not run the call within " + CALL_TIMEOUT, crash);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    public void run(ThrowingRunnable fn) {
        call(() -> {
            fn.run();
            return null;
        });
    }

    /**
     * Polls {@code predicate} on the loop thread until it returns true or {@code timeout}
     * elapses. Returns the final result.
     */
    public boolean eventually(BooleanSupplier predicate, Duration timeout) {
        final long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() - deadline < 0) {
            if (call(predicate::getAsBoolean)) {
                return true;
            }
            try {
                Thread.sleep(2);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return call(predicate::getAsBoolean);
    }

    public boolean eventually(BooleanSupplier predicate) {
        return eventually(predicate, Duration.ofSeconds(10));
    }

    @Override
    public void close() {
        loop.stop();
        try {
            thread.join(CALL_TIMEOUT.toMillis());
            loop.close();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
