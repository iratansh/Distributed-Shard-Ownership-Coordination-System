package dsoc.client;

/**
 * The holder of a lease, as reported by {@code GetOwner} or a watch.
 *
 * @param resource the leased resource
 * @param owner the holder's identity
 * @param token the lease's fencing token
 * @param durationMs the lease duration
 */
public record LeaseOwner(String resource, String owner, long token, long durationMs) {}
