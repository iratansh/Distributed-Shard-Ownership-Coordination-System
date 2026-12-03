package dsoc.consensus;

import dsoc.core.logging.Logger;
import dsoc.protocol.statemachine.v1.Command;
import dsoc.protocol.statemachine.v1.CommandResult;
import dsoc.protocol.statemachine.v1.ExpireLease;
import dsoc.protocol.statemachine.v1.Lease;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Decides lease expiry on the leader (ROADMAP M7, ADR-0010).
 *
 * <p>The replicated state never expires a lease by itself. While this node is the leader, the
 * keeper runs a timer for every lease, measured with {@link System#nanoTime()} (monotonic), and
 * when one runs out it submits an {@code ExpireLease} command naming the token and the renewal the
 * timer was started from. If the lease was renewed or re-granted in the meantime, the command has
 * no effect.
 *
 * <ul>
 *   <li>A timer starts when the keeper learns of a grant or renewal, which is after the leader
 *       applied it, which is after the holder sent its request. So the leader never expires a
 *       lease earlier than the holder's own deadline, given bounded clock-rate drift.
 *   <li>A new leader cannot know how recently its predecessor saw a renewal, so when it becomes
 *       ready it starts every lease's timer from scratch: it waits out a full duration before
 *       expiring anything.
 *   <li>A deposed leader's expiry commands cannot commit.
 * </ul>
 *
 * Expiring later than necessary is always safe; only liveness suffers.
 *
 * <p>Thread-safe: every method hands work to a single executor thread, which owns all state.
 */
final class LeaseKeeper implements AutoCloseable {

    /** Retry delay when an expiry command could not be submitted or committed. */
    static final long RETRY_MS = 500;

    private final Function<Command, CompletableFuture<CommandResult>> submit;
    private final Logger log;
    private final ScheduledExecutorService executor;

    // Executor thread only.
    private boolean leader;
    private final Map<String, Timer> timers = new HashMap<>();

    /** A running timer for one lease state (token and renewal). */
    private record Timer(long token, long renewedAt, ScheduledFuture<?> future) {}

    /** @param submit submits a command through Raft; the future completes with its result */
    LeaseKeeper(Function<Command, CompletableFuture<CommandResult>> submit, Logger log) {
        this.submit = submit;
        this.log = log;
        this.executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            final Thread thread = new Thread(runnable, "dsoc-lease-keeper");
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * This node became the ready leader. {@code leases} is read on the keeper thread, so changes
     * applied after the read arrive through {@link #leaseChanged} afterwards.
     */
    void becameLeader(Supplier<List<Lease>> leases) {
        run(() -> {
            leader = true;
            cancelAll();
            final List<Lease> current = leases.get();
            for (final Lease lease : current) {
                start(lease);
            }
            log.info("leader: timing {} lease(s) from now", current.size());
        });
    }

    void lostLeadership() {
        run(() -> {
            if (leader) {
                log.info("no longer leader: stopping lease timers");
            }
            leader = false;
            cancelAll();
        });
    }

    /** The lease on {@code resource} is now {@code current} (empty if none), as applied. */
    void leaseChanged(String resource, Optional<Lease> current) {
        run(() -> {
            if (!leader) {
                return;
            }
            final Timer timer = timers.get(resource);
            if (current.isEmpty()) {
                if (timer != null) {
                    timer.future().cancel(false);
                    timers.remove(resource);
                }
                return;
            }
            final Lease lease = current.get();
            if (timer != null && timer.token() == lease.getToken() && timer.renewedAt() == lease.getRenewedAt()) {
                return; // Already timing this state; restarting would only delay expiry.
            }
            start(lease);
        });
    }

    /** Leases currently being timed, for tests. */
    CompletableFuture<Integer> timedLeases() {
        final CompletableFuture<Integer> count = new CompletableFuture<>();
        run(() -> count.complete(timers.size()));
        return count;
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }

    // ------------------------------------------------------------------ executor thread

    private void start(Lease lease) {
        final Timer previous = timers.remove(lease.getResource());
        if (previous != null) {
            previous.future().cancel(false);
        }
        schedule(lease.getResource(), lease.getToken(), lease.getRenewedAt(), lease.getDurationMs());
    }

    private void schedule(String resource, long token, long renewedAt, long delayMs) {
        final ScheduledFuture<?> future = executor.schedule(
                () -> fire(resource, token, renewedAt), delayMs, TimeUnit.MILLISECONDS);
        timers.put(resource, new Timer(token, renewedAt, future));
    }

    private void fire(String resource, long token, long renewedAt) {
        final Timer timer = timers.get(resource);
        if (!leader || timer == null || timer.token() != token || timer.renewedAt() != renewedAt) {
            return;
        }
        final Command expire = Command.newBuilder()
                .setExpireLease(ExpireLease.newBuilder().setResource(resource).setToken(token).setRenewedAt(renewedAt))
                .setSubmitTimeMs(System.currentTimeMillis())
                .build();
        var _ = submit.apply(expire).whenComplete((result, failure) -> run(() -> {
            if (failure == null && result.hasLeaseEnded()) {
                // Applied: the state machine reports the outcome through leaseChanged.
                log.debug("expired lease on {} (token {}): {}", resource, token, result.getLeaseEnded().getEnded());
                return;
            }
            // Not committed (for example, leadership is changing): try again while still timing it.
            final Timer current = timers.get(resource);
            if (leader && current != null && current.token() == token && current.renewedAt() == renewedAt) {
                schedule(resource, token, renewedAt, RETRY_MS);
            }
        }));
    }

    private void cancelAll() {
        timers.values().forEach(timer -> timer.future().cancel(false));
        timers.clear();
    }

    private void run(Runnable task) {
        try {
            executor.execute(() -> {
                try {
                    task.run();
                } catch (RuntimeException e) {
                    log.error("lease keeper task failed: {}", e);
                }
            });
        } catch (RejectedExecutionException closed) {
            // Shutting down.
        }
    }
}
