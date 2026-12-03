package dsoc.core.config;

import dsoc.core.logging.LogLevel;
import java.nio.file.Path;
import java.util.List;

/**
 * Static configuration for one node process. See docs/configuration.md.
 *
 * @param peerListen local bind address for node-to-node traffic
 * @param clientListen local bind address for client traffic
 * @param members every member, including this node
 * @param snapshotThreshold applied log entries between automatic state-machine snapshots
 */
public record NodeConfig(
        long nodeId,
        String clusterId,
        HostPort peerListen,
        HostPort clientListen,
        Path dataDir,
        LogLevel logLevel,
        List<ClusterMember> members,
        long snapshotThreshold) {

    public static final long DEFAULT_SNAPSHOT_THRESHOLD = 10_000;

    public NodeConfig {
        members = List.copyOf(members);
        if (snapshotThreshold < 1) {
            throw new IllegalArgumentException("snapshotThreshold must be positive: " + snapshotThreshold);
        }
    }

    /** A configuration with the default snapshot threshold. */
    public NodeConfig(
            long nodeId,
            String clusterId,
            HostPort peerListen,
            HostPort clientListen,
            Path dataDir,
            LogLevel logLevel,
            List<ClusterMember> members) {
        this(nodeId, clusterId, peerListen, clientListen, dataDir, logLevel, members, DEFAULT_SNAPSHOT_THRESHOLD);
    }
}
