package dsoc.consensus;

import dsoc.core.logging.Logger;
import dsoc.protocol.statemachine.v1.Command;
import dsoc.protocol.statemachine.v1.CommandResult;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Decides expiry on the leader (ROADMAP M7–M8, ADR-0010, ADR-0011): of resource leases, of shard
 * map memberships, and of shard handoffs the old owner did not acknowledge.
 *
 * <p>The replicated state never expires anything by itself. While this node is the leader, the
 * keeper runs a timer for every timed entry, measured with {@link System#nanoTime()} (monotonic),
 * and when one runs out it submits the entry's expiry command, which names the token and the
 * renewal the timer was started from. If the entry was renewed or replaced in the meantime, the
 * command has no effect.
 *
 * <ul>
 *   <li>A timer starts when the keeper learns of a grant or renewal, which is after the leader
 *       applied it, which is after the holder sent its request. So the leader never expires an
 *       entry earlier than the holder's own deadline, given bounded clock-rate drift.
 *   <li>A new leader cannot know how recently its predecessor saw a renewal, so when it becomes
 *       ready it starts every timer from scratch: it waits out a full duration before expiring
 *       anything.
 *   <li>A deposed leader's expiry commands cannot commit.
 * </ul>
 *
 * Expiring later than necessary is always safe; only liveness suffers.
 *
 * <p>Entries come in <em>groups</em> (one resource lease; or one shard map's memberships and
 * handoffs). After applying a command, the state machine reports a group's current entries and the
 * keeper reconciles: unchanged entries keep their timers, changed ones restart, removed ones stop.
 *
 * <p>Thread-safe: every method hands work to a single executor thread, which owns all state.
 */
final class LeaseKeeper implements AutoCloseable {

    /** Retry delay when an expiry command could not be submitted or committed. */
    static final long RETRY_MS = 500;

    /**
     * Something with a deadline.
     *
     * @param group the group it belongs to
     * @param key unique within the group
     * @param token identifies the grant
     * @param renewedAt identifies the renewal the deadline counts from
     * @param durationMs time from the renewal to expiry
     * @param expire the command that ends it, if still at this token and renewal
     */
    record Timed(String group, String key, long token, long renewedAt, long durationMs, Command expire) {}

    private final Function<Command, CompletableFuture<CommandResult>> submit;
    private final Logger log;
    private final ScheduledExecutorService executor;

    // Executor thread only: group -> key -> running timer.
    private boolean leader;
    private final Map<String, Map<String, Timer>> groups = new HashMap<>();

    private record Timer(Timed entry, ScheduledFuture<?> future) {
        boolean sameAs(Timed other) {
            return entry.token() == other.token() && entry.renewedAt() == other.renewedAt();
        }
    }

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
     * This node became the ready leader. {@code entries} is read on the keeper thread, so changes
     * applied after the read arrive through {@link #changed} afterwards.
     */
    void becameLeader(Supplier<List<Timed>> entries) {
        run(() -> {
            leader = true;
            cancelAll();
            final List<Timed> current = entries.get();
            for (final Timed entry : current) {
                start(entry);
            }
            log.info("leader: timing {} lease(s), membership(s) and handoff(s) from now", current.size());
        });
    }

    void lostLeadership() {
        run(() -> {
            if (leader) {
                log.info("no longer leader: stopping expiry timers");
            }
            leader = false;
            cancelAll();
        });
    }

    /** {@code group} now has exactly {@code current} timed entries, as applied. */
    void changed(String group, List<Timed> current) {
        run(() -> {
            if (!leader) {
                return;
            }
            final Map<String, Timer> timers = groups.getOrDefault(group, Map.of());
            final Map<String, Timed> wanted = new HashMap<>();
            current.forEach(entry -> wanted.put(entry.key(), entry));
            for (final Timer timer : List.copyOf(timers.values())) {
                if (!wanted.containsKey(timer.entry().key())) {
                    timer.future().cancel(false);
                    remove(timer.entry());
                }
            }
            for (final Timed entry : current) {
                final Timer timer = timers.get(entry.key());
                if (timer == null || !timer.sameAs(entry)) {
                    start(entry); // Restarting an unchanged timer would only delay expiry.
                }
            }
        });
    }

    /** Entries currently being timed, for tests. */
    CompletableFuture<Integer> timedCount() {
        final CompletableFuture<Integer> count = new CompletableFuture<>();
        run(() -> count.complete(groups.values().stream().mapToInt(Map::size).sum()));
        return count;
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }

    // ------------------------------------------------------------------ executor thread

    private void start(Timed entry) {
        schedule(entry, entry.durationMs());
    }

    private void schedule(Timed entry, long delayMs) {
        final Timer previous = groups.computeIfAbsent(entry.group(), g -> new HashMap<>()).get(entry.key());
        if (previous != null) {
            previous.future().cancel(false);
        }
        final ScheduledFuture<?> future = executor.schedule(() -> fire(entry), delayMs, TimeUnit.MILLISECONDS);
        groups.get(entry.group()).put(entry.key(), new Timer(entry, future));
    }

    private void fire(Timed entry) {
        if (!isCurrent(entry)) {
            return;
        }
        final Command expire = entry.expire().toBuilder().setSubmitTimeMs(System.currentTimeMillis()).build();
        var _ = submit.apply(expire).whenComplete((result, failure) -> run(() -> {
            if (failure == null) {
                // Applied: the state machine reports the outcome through changed().
                log.debug("expiry of {} {} applied", entry.group(), entry.key());
                return;
            }
            // Not committed (for example, leadership is changing): try again while still timing it.
            if (isCurrent(entry)) {
                schedule(entry, RETRY_MS);
            }
        }));
    }

    private boolean isCurrent(Timed entry) {
        final Map<String, Timer> timers = groups.get(entry.group());
        final Timer timer = timers == null ? null : timers.get(entry.key());
        return leader && timer != null && timer.sameAs(entry);
    }

    private void remove(Timed entry) {
        final Map<String, Timer> timers = groups.get(entry.group());
        if (timers != null) {
            timers.remove(entry.key());
            if (timers.isEmpty()) {
                groups.remove(entry.group());
            }
        }
    }

    private void cancelAll() {
        groups.values().forEach(timers -> timers.values().forEach(timer -> timer.future().cancel(false)));
        groups.clear();
    }

    private void run(Runnable task) {
        try {
            executor.execute(() -> {
                try {
                    task.run();
                } catch (RuntimeException e) {
                    log.error("expiry keeper task failed: {}", e);
                }
            });
        } catch (RejectedExecutionException closed) {
            // Shutting down.
        }
    }
}
