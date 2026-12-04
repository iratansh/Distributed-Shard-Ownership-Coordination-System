package dsoc.consensus;

import dsoc.core.config.NodeConfig;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.RaftConfigKeys;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.rpc.SupportedRpcType;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.SizeInBytes;
import org.apache.ratis.util.TimeDuration;

/**
 * Builds the Ratis server properties for a node and checks the settings that affect safety.
 *
 * <p>The safety-relevant settings (ADR-0005) are set explicitly even where they equal Ratis's
 * defaults, so a change of default in a future Ratis release cannot silently weaken them, and
 * {@link #requireSafe} rejects any properties where they have been changed.
 */
public final class RatisProperties {

    /** Subdirectory of {@code data_dir} that holds Ratis storage. */
    public static final String STORAGE_SUBDIR = "ratis";

    /** Snapshot files kept per node; older ones are deleted after each new snapshot. */
    public static final int SNAPSHOTS_RETAINED = 2;
    /** Segments are preallocated in chunks of at most this size (Ratis's default). */
    static final long PREALLOCATED_MAX_BYTES = 4L * 1024 * 1024;

    private RatisProperties() {}

    public static Path storageRoot(NodeConfig config) {
        return config.dataDir().resolve(STORAGE_SUBDIR);
    }

    public static RaftProperties forNode(NodeConfig config, ConsensusOptions options) {
        final RaftProperties properties = new RaftProperties();

        RaftConfigKeys.Rpc.setType(properties, SupportedRpcType.GRPC);
        GrpcConfigKeys.Server.setHost(properties, config.peerListen().host());
        GrpcConfigKeys.Server.setPort(properties, config.peerListen().port());
        RaftServerConfigKeys.setStorageDir(properties, List.of(storageRoot(config).toFile()));

        RaftServerConfigKeys.Rpc.setTimeoutMin(properties, millis(options.electionTimeoutMin().toMillis()));
        RaftServerConfigKeys.Rpc.setTimeoutMax(properties, millis(options.electionTimeoutMax().toMillis()));

        // State-machine snapshots (ROADMAP M4): taken every snapshotThreshold applied entries.
        RaftServerConfigKeys.Snapshot.setAutoTriggerEnabled(properties, true);
        RaftServerConfigKeys.Snapshot.setAutoTriggerThreshold(properties, options.snapshotThreshold());
        RaftServerConfigKeys.Snapshot.setCreationGap(
                properties, Math.min(options.snapshotThreshold(), RaftServerConfigKeys.Snapshot.CREATION_GAP_DEFAULT));
        RaftServerConfigKeys.Snapshot.setRetentionFileNum(properties, SNAPSHOTS_RETAINED);

        // Log purging (ROADMAP M9). Ratis purges whole closed segments, so the segment size bounds
        // how much log outlives a snapshot. Purge up to the snapshot even while a follower lags or
        // is down (it then installs the snapshot), so the log stays bounded through long outages;
        // keep the last snapshot threshold's worth of entries, so a briefly lagging follower still
        // catches up from the log.
        RaftServerConfigKeys.Log.setSegmentSizeMax(properties, SizeInBytes.valueOf(options.logSegmentBytes()));
        RaftServerConfigKeys.Log.setPreallocatedSize(
                properties, SizeInBytes.valueOf(Math.min(options.logSegmentBytes(), PREALLOCATED_MAX_BYTES)));
        RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(properties, true);
        RaftServerConfigKeys.Log.setPurgePreservationLogNum(properties, options.snapshotThreshold());
        RaftServerConfigKeys.Log.setPurgeGap(
                properties, (int) Math.min(options.snapshotThreshold(), RaftServerConfigKeys.Snapshot.CREATION_GAP_DEFAULT));

        // Safety-relevant settings (ADR-0005). Checked again by requireSafe().
        RaftServerConfigKeys.Log.setUnsafeFlushEnabled(properties, false);
        RaftServerConfigKeys.Log.setAsyncFlushEnabled(properties, false);
        RaftServerConfigKeys.Read.setOption(properties, RaftServerConfigKeys.Read.Option.LINEARIZABLE);
        RaftServerConfigKeys.Read.setLeaderLeaseEnabled(properties, false);
        RaftServerConfigKeys.Read.setLeaderHeartbeatCheckEnabled(properties, true);

        options.overrides().accept(properties);
        return properties;
    }

    /** Describes every safety-relevant setting that differs from ADR-0005; empty if none. */
    public static List<String> safetyViolations(RaftProperties properties) {
        final List<String> violations = new ArrayList<>();
        if (RaftServerConfigKeys.Log.unsafeFlushEnabled(properties)) {
            violations.add(RaftServerConfigKeys.Log.UNSAFE_FLUSH_ENABLED_KEY
                    + " must be false: followers would acknowledge entries before they are durable");
        }
        if (RaftServerConfigKeys.Log.asyncFlushEnabled(properties)) {
            violations.add(RaftServerConfigKeys.Log.ASYNC_FLUSH_ENABLED_KEY
                    + " must be false until its durability impact is analysed");
        }
        if (RaftServerConfigKeys.Read.option(properties) != RaftServerConfigKeys.Read.Option.LINEARIZABLE) {
            violations.add(RaftServerConfigKeys.Read.OPTION_KEY
                    + " must be LINEARIZABLE: a deposed leader could otherwise serve stale reads");
        }
        if (!RaftServerConfigKeys.Read.leaderHeartbeatCheckEnabled(properties)) {
            violations.add(RaftServerConfigKeys.Read.LEADER_HEARTBEAT_CHECK_ENABLED_KEY
                    + " must be true: without it the leader answers ReadIndex without confirming its leadership");
        }
        if (RaftServerConfigKeys.Read.leaderLeaseEnabled(properties)) {
            violations.add(RaftServerConfigKeys.Read.LEADER_LEASE_ENABLED_KEY
                    + " must be false: leader leases depend on clock assumptions not yet documented");
        }
        return violations;
    }

    /** Throws if any safety-relevant setting differs from ADR-0005. */
    public static void requireSafe(RaftProperties properties) {
        final List<String> violations = safetyViolations(properties);
        if (!violations.isEmpty()) {
            throw new IllegalStateException("unsafe Ratis configuration: " + String.join("; ", violations));
        }
    }

    private static TimeDuration millis(long value) {
        return TimeDuration.valueOf(value, TimeUnit.MILLISECONDS);
    }
}
