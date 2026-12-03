package dsoc.client;

import java.util.concurrent.ConcurrentHashMap;

/**
 * The downstream half of fencing (ROADMAP M7, ADR-0010): a resource that leaseholders change
 * keeps one of these and admits a change only if its fencing token is at least the highest token
 * seen for that resource.
 *
 * <p>Why: a lease alone cannot stop a holder that paused (a long garbage collection, a stopped
 * VM) and woke up after its lease ended and someone else got it. The new holder's token is higher,
 * and once the resource has seen it, the old holder's requests are rejected. The resource must
 * check and record the token atomically with the change it protects; {@link #admit} does both.
 *
 * <p>Thread-safe.
 */
public final class FencingGuard {

    private final ConcurrentHashMap<String, Long> highest = new ConcurrentHashMap<>();

    /**
     * Admits a change to {@code resource} made under {@code token}, and remembers the token.
     *
     * @return false if a higher token has already been seen: the caller's lease is stale, and the
     *     change must be refused
     */
    public boolean admit(String resource, long token) {
        final long[] admitted = {0};
        highest.compute(resource, (key, seen) -> {
            if (seen == null || token >= seen) {
                admitted[0] = 1;
                return token;
            }
            return seen;
        });
        return admitted[0] == 1;
    }

    /** The highest token admitted for {@code resource}, or 0. */
    public long highest(String resource) {
        return highest.getOrDefault(resource, 0L);
    }
}
