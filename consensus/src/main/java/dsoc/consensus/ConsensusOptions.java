package dsoc.consensus;

import java.time.Duration;
import java.util.Objects;

/**
 * Tunables for the Ratis server that are not part of the node configuration file.
 *
 * <p>Election timeouts are deliberately longer than Ratis's defaults (150–300 ms). A JVM
 * garbage-collection pause or a throttled shared-core VM can stall a healthy leader for hundreds
 * of milliseconds, and every stall longer than the election timeout causes a needless election.
 * The defaults are revisited with measured pause times in ROADMAP M10.
 *
 * @param electionTimeoutMin lower bound of the randomized election timeout
 * @param electionTimeoutMax upper bound of the randomized election timeout
 */
public record ConsensusOptions(Duration electionTimeoutMin, Duration electionTimeoutMax) {

    public static final ConsensusOptions DEFAULTS =
            new ConsensusOptions(Duration.ofSeconds(1), Duration.ofSeconds(2));

    public ConsensusOptions {
        Objects.requireNonNull(electionTimeoutMin, "electionTimeoutMin");
        Objects.requireNonNull(electionTimeoutMax, "electionTimeoutMax");
        if (electionTimeoutMin.toMillis() <= 0) {
            throw new IllegalArgumentException("electionTimeoutMin must be at least 1 ms");
        }
        if (electionTimeoutMax.compareTo(electionTimeoutMin) <= 0) {
            throw new IllegalArgumentException("electionTimeoutMax must be greater than electionTimeoutMin");
        }
    }
}
