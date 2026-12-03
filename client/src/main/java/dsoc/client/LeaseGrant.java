package dsoc.client;

/**
 * A lease this client holds.
 *
 * <p>Act as the resource's owner only while {@link #isValid()}, and present {@link #token()} to
 * every resource you change: a process that pauses (for example in a long garbage collection) can
 * wake up after its lease ended, and only the token lets the resource reject it.
 *
 * @param resource the leased resource
 * @param owner the owner identity given when acquiring
 * @param token the fencing token: higher for every later grant on any resource
 * @param durationMs the lease duration in the cluster
 * @param validUntilNanos {@link System#nanoTime()} after which this client must stop acting as
 *     owner: the send time of the acquire or renew request plus the validity the cluster reported,
 *     which is shorter than the duration by a safety margin
 */
public record LeaseGrant(String resource, String owner, long token, long durationMs, long validUntilNanos) {

    public boolean isValid() {
        return System.nanoTime() - validUntilNanos < 0;
    }

    /** Milliseconds of validity left, or 0. */
    public long remainingMillis() {
        return Math.max(0, (validUntilNanos - System.nanoTime()) / 1_000_000);
    }
}
