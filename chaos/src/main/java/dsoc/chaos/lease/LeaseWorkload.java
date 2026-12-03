package dsoc.chaos.lease;

import dsoc.chaos.lease.LeaseChecker.Grant;
import dsoc.chaos.lease.LeaseChecker.Write;
import dsoc.client.DsocClient;
import dsoc.client.DsocException;
import dsoc.client.FencingGuard;
import dsoc.client.LeaseGrant;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Lease holders competing for one resource and writing to a fenced store (ROADMAP M7).
 *
 * <p>Each holder loops: acquire the lease; while it is valid, write to the store with its token,
 * renewing when half the validity is used. Holders sometimes <em>pause</em> (sleep) between
 * checking validity and writing, for longer than the lease, as a garbage-collection pause would:
 * their lease expires, someone else gets it, and when they wake up their write must be refused if
 * the store has already seen the newer token.
 *
 * <p>The store is a {@link FencingGuard} plus a log of accepted writes, updated atomically. All
 * observations go to {@link LeaseChecker}.
 */
public final class LeaseWorkload {

    public static final String RESOURCE = "fenced-resource";

    private final int holders;
    private final Duration leaseDuration;
    private final long overtrustNanos;
    private final Supplier<DsocClient> clients;
    private final AtomicBoolean stop = new AtomicBoolean();
    private final List<Thread> threads = new ArrayList<>();

    // The fenced store. Guarded by itself.
    private final FencingGuard guard = new FencingGuard();
    private final List<Write> accepted = new ArrayList<>();
    private final AtomicLong rejected = new AtomicLong();
    private final AtomicLong pauses = new AtomicLong();

    // Guarded by itself.
    private final List<Grant> grants = new ArrayList<>();

    public LeaseWorkload(int holders, Duration leaseDuration, Supplier<DsocClient> clients) {
        this(holders, leaseDuration, Duration.ZERO, clients);
    }

    /**
     * @param overtrust for negative controls only: holders treat their leases as valid this much
     *     longer than the cluster said, which must produce overlapping validity windows
     */
    public LeaseWorkload(int holders, Duration leaseDuration, Duration overtrust, Supplier<DsocClient> clients) {
        this.holders = holders;
        this.leaseDuration = leaseDuration;
        this.overtrustNanos = overtrust.toNanos();
        this.clients = clients;
    }

    public void start(long seed) {
        final SplittableRandom seeds = new SplittableRandom(seed);
        for (int h = 0; h < holders; h++) {
            final String name = "holder-" + h;
            final SplittableRandom random = seeds.split();
            threads.add(Thread.ofPlatform().name(name).start(() -> run(name, random)));
        }
    }

    public void stop() throws InterruptedException {
        stop.set(true);
        for (final Thread thread : threads) {
            thread.join();
        }
    }

    public List<Grant> grants() {
        synchronized (grants) {
            return List.copyOf(grants);
        }
    }

    public List<Write> acceptedWrites() {
        synchronized (guard) {
            return List.copyOf(accepted);
        }
    }

    /** Writes the store refused because a newer token had been seen. */
    public long rejectedWrites() {
        return rejected.get();
    }

    /** Simulated pauses longer than the lease. */
    public long pauses() {
        return pauses.get();
    }

    private void run(String name, SplittableRandom random) {
        try (DsocClient client = clients.get()) {
            while (!stop.get()) {
                try {
                    final Optional<LeaseGrant> acquired = client.acquireLease(RESOURCE, name, leaseDuration);
                    final long received = System.nanoTime();
                    if (acquired.isEmpty()) {
                        Thread.sleep(50 + random.nextInt(100));
                        continue;
                    }
                    hold(client, name, acquired.get(), received, random);
                } catch (DsocException e) {
                    pause(200);
                } catch (InterruptedException e) {
                    return;
                }
            }
        }
    }

    /** Uses a lease until it is lost, released or the workload stops; records the grant. */
    private void hold(DsocClient client, String name, LeaseGrant first, long received, SplittableRandom random)
            throws InterruptedException {
        LeaseGrant lease = first;
        long validUntil = lease.validUntilNanos() + overtrustNanos;
        try {
            final int writesBeforeRelease = random.nextInt(4) == 0 ? 3 + random.nextInt(10) : Integer.MAX_VALUE;
            for (int writes = 0; !stop.get() && writes < writesBeforeRelease; writes++) {
                if (System.nanoTime() - (lease.validUntilNanos() + overtrustNanos) >= 0) {
                    return;
                }
                if (random.nextInt(25) == 0) {
                    // A "GC pause" between checking the lease and using it, longer than the lease.
                    pauses.incrementAndGet();
                    Thread.sleep(leaseDuration.toMillis() + random.nextInt((int) leaseDuration.toMillis()));
                }
                write(name, lease.token());
                Thread.sleep(20);
                if (lease.remainingMillis() < leaseDuration.toMillis() / 2) {
                    final Optional<LeaseGrant> renewed;
                    try {
                        renewed = client.renewLease(lease);
                    } catch (DsocException e) {
                        continue; // Unknown: keep the old validity and try again.
                    }
                    if (renewed.isEmpty()) {
                        return; // Lost.
                    }
                    lease = renewed.get();
                    validUntil = Math.max(validUntil, lease.validUntilNanos() + overtrustNanos);
                }
            }
            if (!stop.get()) {
                validUntil = Math.min(validUntil, System.nanoTime()); // Stop acting before releasing.
                try {
                    client.releaseLease(lease);
                } catch (DsocException e) {
                    // It will expire.
                }
            }
        } finally {
            synchronized (grants) {
                grants.add(new Grant(RESOURCE, first.token(), name, received, validUntil));
            }
        }
    }

    /** The fenced store: admit and record atomically. */
    private void write(String name, long token) {
        synchronized (guard) {
            if (guard.admit(RESOURCE, token)) {
                accepted.add(new Write(RESOURCE, token, name, System.nanoTime()));
            } else {
                rejected.incrementAndGet();
            }
        }
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
