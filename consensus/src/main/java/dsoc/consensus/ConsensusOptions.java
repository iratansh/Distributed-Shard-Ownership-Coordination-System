package dsoc.consensus;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Consumer;
import org.apache.ratis.conf.RaftProperties;

/**
 * Tunables for the Ratis server that are not derived directly from the node configuration.
 *
 * <p>Election timeouts are deliberately longer than Ratis's defaults (150–300 ms). A JVM
 * garbage-collection pause or a throttled shared-core VM can stall a healthy leader for hundreds
 * of milliseconds, and every stall longer than the election timeout causes a needless election.
 * Revisit the defaults against measured pause times (docs/performance.md).
 *
 * @param electionTimeoutMin lower bound of the randomized election timeout
 * @param electionTimeoutMax upper bound of the randomized election timeout
 * @param snapshotThreshold applied log entries between automatic state-machine snapshots
 * @param logSegmentBytes maximum size of one Raft log segment; the log is purged in whole segments
 * @param overrides extra Ratis properties applied last, for tests (for example small log segments
 *     to exercise log purging). The safety check still runs afterwards, so overrides cannot weaken
 *     the settings in ADR-0005.
 */
public record ConsensusOptions(
        Duration electionTimeoutMin,
        Duration electionTimeoutMax,
        long snapshotThreshold,
        long logSegmentBytes,
        Consumer<RaftProperties> overrides) {

    public static final ConsensusOptions DEFAULTS = new ConsensusOptions(
            Duration.ofSeconds(1), Duration.ofSeconds(2), 10_000, 8L * 1024 * 1024, properties -> {});

    public ConsensusOptions {
        Objects.requireNonNull(electionTimeoutMin, "electionTimeoutMin");
        Objects.requireNonNull(electionTimeoutMax, "electionTimeoutMax");
        Objects.requireNonNull(overrides, "overrides");
        if (electionTimeoutMin.toMillis() <= 0) {
            throw new IllegalArgumentException("electionTimeoutMin must be at least 1 ms");
        }
        if (electionTimeoutMax.compareTo(electionTimeoutMin) <= 0) {
            throw new IllegalArgumentException("electionTimeoutMax must be greater than electionTimeoutMin");
        }
        if (snapshotThreshold < 1) {
            throw new IllegalArgumentException("snapshotThreshold must be positive");
        }
        if (logSegmentBytes < 64 * 1024) {
            throw new IllegalArgumentException("logSegmentBytes must be at least 64 KiB");
        }
    }

    public ConsensusOptions withElectionTimeouts(Duration min, Duration max) {
        return new ConsensusOptions(min, max, snapshotThreshold, logSegmentBytes, overrides);
    }

    public ConsensusOptions withSnapshotThreshold(long threshold) {
        return new ConsensusOptions(electionTimeoutMin, electionTimeoutMax, threshold, logSegmentBytes, overrides);
    }

    public ConsensusOptions withLogSegmentBytes(long bytes) {
        return new ConsensusOptions(electionTimeoutMin, electionTimeoutMax, snapshotThreshold, bytes, overrides);
    }

    public ConsensusOptions withOverrides(Consumer<RaftProperties> newOverrides) {
        return new ConsensusOptions(electionTimeoutMin, electionTimeoutMax, snapshotThreshold, logSegmentBytes, newOverrides);
    }
}
