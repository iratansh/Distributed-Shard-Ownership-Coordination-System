package dsoc.client;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Runs a worker's membership in a shard map (ROADMAP M8, ADR-0011) and tells the application which
 * shards it may use.
 *
 * <p>The worker joins, then renews its membership every third of its duration. Each renewal
 * returns the shards the cluster assigns it:
 *
 * <ul>
 *   <li>a shard newly {@code OWNED} is reported with {@link Listener#shardAssigned}, with its
 *       fencing token;
 *   <li>a shard {@code HANDING_OFF} is reported with {@link Listener#shardRevoked}; the
 *       application must have stopped using it when that call returns, and the worker then
 *       acknowledges the handoff;
 *   <li>a shard that disappeared is revoked too.
 * </ul>
 *
 * If no renewal succeeds before the last one's validity runs out (send time + duration − margin),
 * every shard is revoked; if the membership was lost, the worker joins again. Callbacks run on the
 * worker's thread, one at a time.
 *
 * <p>Use a shard only between {@code shardAssigned} and {@code shardRevoked}, check {@link
 * #owns} before each step that matters, and send the shard's token with every change so that the
 * data store can reject a worker that paused past its validity.
 *
 * <p>Owns its {@link DsocClient}. Thread-safe.
 */
public final class ShardWorker implements AutoCloseable {

    /** Told about ownership changes, on the worker's thread. */
    public interface Listener {
        /** This worker now owns {@code shard}, with fencing token {@code token}. */
        void shardAssigned(int shard, long token);

        /** This worker must stop using {@code shard} before returning. */
        void shardRevoked(int shard);
    }

    /**
     * When this worker owned a shard, for tests and metrics.
     *
     * @param startNanos when the renewal granting it arrived
     * @param endNanos when it was revoked, or {@link Long#MAX_VALUE} while still owned
     */
    public record Ownership(int shard, long token, long startNanos, long endNanos) {}

    private final DsocClient client;
    private final String map;
    private final String member;
    private final Duration duration;
    private final Listener listener;
    private final Thread thread;
    private volatile boolean stopping;
    private volatile boolean crashed;

    // Guarded by this.
    private final Map<Integer, Long> owned = new HashMap<>();
    private final Map<Integer, Long> since = new HashMap<>();
    private final List<Ownership> history = new ArrayList<>();
    private long validUntilNanos;
    private Optional<MembershipView> membership = Optional.empty();

    public ShardWorker(DsocClient client, String map, String member, Duration duration, Listener listener) {
        this.client = Objects.requireNonNull(client);
        this.map = Objects.requireNonNull(map);
        this.member = Objects.requireNonNull(member);
        this.duration = Objects.requireNonNull(duration);
        this.listener = Objects.requireNonNull(listener);
        this.thread = Thread.ofPlatform().name("shard-worker-" + member).unstarted(this::run);
    }

    public ShardWorker start() {
        thread.start();
        return this;
    }

    public String member() {
        return member;
    }

    /** Whether this worker may use {@code shard} now. */
    public synchronized boolean owns(int shard) {
        return owned.containsKey(shard) && System.nanoTime() - validUntilNanos < 0;
    }

    /** The fencing token of an owned shard. */
    public synchronized Optional<Long> token(int shard) {
        return Optional.ofNullable(owned.get(shard));
    }

    public synchronized List<Integer> ownedShards() {
        return owned.keySet().stream().sorted().toList();
    }

    /** Every ownership interval so far, including current ones. */
    public synchronized List<Ownership> history() {
        final List<Ownership> all = new ArrayList<>(history);
        owned.forEach((shard, token) -> all.add(new Ownership(shard, token, since.get(shard), Long.MAX_VALUE)));
        return all;
    }

    /** Leaves the map (its shards move at once) and stops. Idempotent; does nothing after {@link #crash}. */
    @Override
    public void close() {
        if (stopping) {
            return;
        }
        stopping = true;
        thread.interrupt();
        join();
        synchronized (this) {
            revokeAll();
            membership.ifPresent(m -> {
                try {
                    client.leaveShardMap(m);
                } catch (DsocException e) {
                    // It will expire.
                }
            });
        }
        client.close();
    }

    /** For tests: stops at once without leaving or acknowledging, like a crashed process. */
    public void crash() {
        if (stopping) {
            return;
        }
        crashed = true;
        stopping = true;
        thread.interrupt();
        join();
        synchronized (this) {
            revokeAll();
        }
        client.close();
    }

    private void join() {
        try {
            thread.join(TimeUnit.SECONDS.toMillis(30));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void run() {
        final long intervalMs = Math.max(50, duration.toMillis() / 3);
        while (!stopping) {
            try {
                final Optional<MembershipView> current;
                synchronized (this) {
                    current = membership;
                }
                final Optional<MembershipView> next = current.isEmpty()
                        ? Optional.of(client.joinShardMap(map, member, duration))
                        : client.renewMembership(current.get());
                if (crashed) {
                    return;
                }
                synchronized (this) {
                    if (next.isEmpty()) {
                        membership = Optional.empty(); // Lost: stop everything, join again.
                        revokeAll();
                    } else {
                        membership = next;
                        apply(next.get());
                    }
                }
            } catch (DsocException e) {
                // Keep the old validity; it is checked below.
            }
            synchronized (this) {
                if (System.nanoTime() - validUntilNanos >= 0) {
                    revokeAll();
                }
            }
            try {
                Thread.sleep(intervalMs);
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    /** Applies a renewal's assignments. Holds the lock. */
    private void apply(MembershipView view) {
        validUntilNanos = view.validUntilNanos();
        final List<Integer> toAcknowledge = new ArrayList<>();
        final Map<Integer, MembershipView.Shard> listed = new HashMap<>();
        view.shards().forEach(shard -> listed.put(shard.shard(), shard));
        for (final int shard : List.copyOf(owned.keySet())) {
            final MembershipView.Shard now = listed.get(shard);
            if (now == null || now.handingOff() || now.token() != owned.get(shard)) {
                revoke(shard);
            }
        }
        for (final MembershipView.Shard shard : view.shards()) {
            if (shard.handingOff()) {
                toAcknowledge.add(shard.shard());
            } else if (!owned.containsKey(shard.shard())) {
                owned.put(shard.shard(), shard.token());
                since.put(shard.shard(), System.nanoTime());
                listener.shardAssigned(shard.shard(), shard.token());
            }
        }
        for (final int shard : toAcknowledge) {
            try {
                client.acknowledgeHandoff(map, shard, listed.get(shard).token());
            } catch (DsocException e) {
                // Retried at the next renewal while still handing off; otherwise the leader times it out.
            }
        }
    }

    private void revokeAll() {
        for (final int shard : List.copyOf(owned.keySet())) {
            revoke(shard);
        }
    }

    private void revoke(int shard) {
        final Long token = owned.remove(shard);
        final Long start = since.remove(shard);
        if (token != null) {
            listener.shardRevoked(shard);
            // owns() stopped answering true at the validity deadline, even if this runs later.
            final long now = System.nanoTime();
            history.add(new Ownership(shard, token, start, now - validUntilNanos < 0 ? now : validUntilNanos));
        }
    }
}
