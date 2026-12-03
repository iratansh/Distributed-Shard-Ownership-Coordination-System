package dsoc.net.tcp;

import java.time.Duration;
import java.util.SplittableRandom;

/**
 * Exponential backoff with jitter for reconnect attempts.
 *
 * <p>The un-jittered delay starts at {@code initial} and doubles after every call to {@link
 * #next()}, up to {@code max}. Each returned delay is drawn uniformly from [delay / 2, delay], so
 * peers that lost a connection at the same moment do not retry in lockstep.
 *
 * <p>Not thread-safe.
 */
public final class Backoff {

    public record Options(Duration initial, Duration max) {
        public static final Options DEFAULTS = new Options(Duration.ofMillis(50), Duration.ofSeconds(5));
    }

    private final long initialMs;
    private final long maxMs;
    private final SplittableRandom random;
    private long currentMs;

    public Backoff(Options options, long seed) {
        this.initialMs = Math.max(1, options.initial().toMillis());
        this.maxMs = Math.max(initialMs, options.max().toMillis());
        this.random = new SplittableRandom(seed);
        this.currentMs = initialMs;
    }

    public Duration next() {
        final long base = currentMs;
        currentMs = Math.min(currentMs * 2, maxMs);
        return Duration.ofMillis(random.nextLong(base / 2, base + 1));
    }

    public void reset() {
        currentMs = initialMs;
    }
}
