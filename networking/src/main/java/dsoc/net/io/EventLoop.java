package dsoc.net.io;

import dsoc.core.logging.Logger;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.CancelledKeyException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SelectableChannel;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.PriorityQueue;

/**
 * A single-threaded reactor over a NIO {@link Selector} (epoll on Linux), with timers and a
 * cross-thread task queue.
 *
 * <p>Threading contract:
 *
 * <ul>
 *   <li>{@link #run()} is called once; the calling thread becomes the loop thread.
 *   <li>{@link #post} and {@link #stop} may be called from any thread.
 *   <li>Every other method must be called on the loop thread, or before {@code run()} starts /
 *       after it returns (single-threaded setup and teardown). Violations throw {@link
 *       IllegalStateException}.
 * </ul>
 *
 * <p>Readiness is level-triggered. Each iteration dispatches I/O readiness, then expired timers,
 * then posted tasks.
 */
public final class EventLoop implements AutoCloseable {

    /** Receives readiness for a watched channel ({@link SelectionKey} OP_* bits). */
    @FunctionalInterface
    public interface IoHandler {
        void onReady(int readyOps);
    }

    /** A channel registration. Loop-thread only. */
    public final class Watch {
        private final SelectionKey key;

        private Watch(SelectionKey key) {
            this.key = key;
        }

        /** Replaces the interest set (OP_READ, OP_WRITE, ...). No-op once cancelled. */
        public void setInterest(int ops) {
            checkInLoopThread();
            if (key.isValid()) {
                key.interestOps(ops);
            }
        }

        /**
         * Stops watching. Readiness already collected in the current iteration is not delivered.
         * Closing the channel also cancels its watch.
         */
        public void cancel() {
            checkInLoopThread();
            key.cancel();
        }

        public boolean isActive() {
            return key.isValid();
        }
    }

    /** A one-shot timer. Loop-thread only. */
    public static final class Timer {
        private final long deadlineNanos;
        private final long sequence;
        private Runnable task; // Null once fired or cancelled.

        private Timer(long deadlineNanos, long sequence, Runnable task) {
            this.deadlineNanos = deadlineNanos;
            this.sequence = sequence;
            this.task = task;
        }

        /** No-op if the timer already fired or was cancelled. */
        public void cancel() {
            task = null;
        }
    }

    private static final Comparator<Timer> TIMER_ORDER =
            Comparator.<Timer>comparingLong(t -> t.deadlineNanos).thenComparingLong(t -> t.sequence);

    private final Logger log;
    private final Selector selector;
    private volatile boolean stopRequested;
    private volatile Thread loopThread;
    private boolean started;

    // Loop-thread state. Cancelled timers stay in the heap and are skipped lazily.
    private final PriorityQueue<Timer> timers = new PriorityQueue<>(TIMER_ORDER);
    private long timerSequence;
    private final List<Timer> dueTimers = new ArrayList<>();

    private final Object postLock = new Object();
    private List<Runnable> posted = new ArrayList<>(); // Guarded by postLock.
    private List<Runnable> running = new ArrayList<>();

    public EventLoop(Logger log) throws IOException {
        this.log = Objects.requireNonNull(log);
        this.selector = Selector.open();
    }

    /** Runs until {@link #stop()} is called. May be called only once. */
    public void run() {
        synchronized (this) {
            if (started) {
                throw new IllegalStateException("EventLoop.run() may only be called once");
            }
            started = true;
        }
        loopThread = Thread.currentThread();
        try {
            while (!stopRequested) {
                select();
                dispatchReadyChannels();
                runDueTimers();
                runPostedTasks();
            }
        } finally {
            loopThread = null;
        }
    }

    /** Requests {@link #run()} to return after the current iteration. Thread-safe. */
    public void stop() {
        stopRequested = true;
        selector.wakeup();
    }

    /** Queues {@code task} to run on the loop thread. Thread-safe. */
    public void post(Runnable task) {
        Objects.requireNonNull(task);
        final boolean wasEmpty;
        synchronized (postLock) {
            wasEmpty = posted.isEmpty();
            posted.add(task);
        }
        // A non-empty queue means a wakeup is already pending, or the loop will
        // see the queue before its next select.
        if (wasEmpty && Thread.currentThread() != loopThread) {
            selector.wakeup();
        }
    }

    public boolean inLoopThread() {
        final Thread owner = loopThread;
        return owner == null || owner == Thread.currentThread();
    }

    public void checkInLoopThread() {
        if (!inLoopThread()) {
            throw new IllegalStateException(
                    "called from " + Thread.currentThread().getName() + ", not the loop thread");
        }
    }

    /**
     * Watches a nonblocking channel for {@code ops}. If the channel already has a live
     * registration with this loop (for example, a connecting socket being handed to a
     * connection), that registration is re-targeted to {@code handler} instead of creating a new
     * one: NIO does not allow re-registering a channel whose previous key was cancelled until the
     * next select.
     */
    public Watch watch(SelectableChannel channel, int ops, IoHandler handler)
            throws ClosedChannelException {
        checkInLoopThread();
        Objects.requireNonNull(handler);
        final SelectionKey existing = channel.keyFor(selector);
        if (existing != null && existing.isValid()) {
            existing.attach(handler);
            existing.interestOps(ops);
            return new Watch(existing);
        }
        return new Watch(channel.register(selector, ops, handler));
    }

    /**
     * Runs {@code task} once after {@code delay} (millisecond resolution, never early). Timers
     * created while timers are firing run no earlier than the next iteration.
     */
    public Timer runAfter(Duration delay, Runnable task) {
        checkInLoopThread();
        final long delayNanos = Math.max(0, delay.toNanos());
        final Timer timer = new Timer(System.nanoTime() + delayNanos, timerSequence++, task);
        timers.add(timer);
        return timer;
    }

    /** Monotonic time in nanoseconds, for elapsed-time measurements. */
    public long nanoTime() {
        return System.nanoTime();
    }

    /** Closes the selector. Call after {@link #run()} returns (or if it never ran). */
    @Override
    public void close() throws IOException {
        selector.close();
    }

    private void select() {
        final boolean hasPosted;
        synchronized (postLock) {
            hasPosted = !posted.isEmpty();
        }
        final long timeoutMs = hasPosted ? 0 : nextTimeoutMs();
        try {
            if (timeoutMs == 0) {
                selector.selectNow();
            } else if (timeoutMs < 0) {
                selector.select();
            } else {
                selector.select(timeoutMs);
            }
        } catch (IOException e) {
            log.error("select failed: {}", e.getMessage());
            throw new UncheckedIOException(e);
        }
    }

    private void dispatchReadyChannels() {
        final Iterator<SelectionKey> keys = selector.selectedKeys().iterator();
        while (keys.hasNext()) {
            final SelectionKey key = keys.next();
            keys.remove();
            if (!key.isValid()) {
                continue; // Cancelled earlier in this iteration.
            }
            final int ready;
            try {
                ready = key.readyOps();
            } catch (CancelledKeyException e) {
                continue;
            }
            ((IoHandler) key.attachment()).onReady(ready);
        }
    }

    /** -1 for no timers, otherwise milliseconds until the earliest one (rounded up). */
    private long nextTimeoutMs() {
        while (!timers.isEmpty() && timers.peek().task == null) {
            timers.poll(); // Cancelled.
        }
        if (timers.isEmpty()) {
            return -1;
        }
        final long remaining = timers.peek().deadlineNanos - System.nanoTime();
        if (remaining <= 0) {
            return 0;
        }
        return (remaining + 999_999) / 1_000_000;
    }

    private void runDueTimers() {
        final long now = System.nanoTime();
        // Collect first, then run: timers scheduled by callbacks wait for the next
        // iteration, so a zero-delay timer that reschedules itself cannot starve I/O.
        dueTimers.clear();
        while (!timers.isEmpty() && timers.peek().deadlineNanos - now <= 0) {
            dueTimers.add(timers.poll());
        }
        for (final Timer timer : dueTimers) {
            final Runnable task = timer.task;
            if (task != null) { // Not cancelled, possibly by an earlier timer in this batch.
                timer.task = null;
                task.run();
            }
        }
        dueTimers.clear();
    }

    private void runPostedTasks() {
        synchronized (postLock) {
            final List<Runnable> swap = running;
            running = posted;
            posted = swap;
        }
        try {
            for (final Runnable task : running) {
                task.run();
            }
        } finally {
            running.clear();
        }
    }
}
