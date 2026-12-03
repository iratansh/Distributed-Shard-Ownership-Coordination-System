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
 * @param logSegmentKib maximum size of one Raft log segment file, in KiB; the log is purged in whole
 *     segments
 */
public record NodeConfig(
        long nodeId,
        String clusterId,
        HostPort peerListen,
        HostPort clientListen,
        Path dataDir,
        LogLevel logLevel,
        List<ClusterMember> members,
        long snapshotThreshold,
        int logSegmentKib) {

    public static final long DEFAULT_SNAPSHOT_THRESHOLD = 10_000;
    public static final int DEFAULT_LOG_SEGMENT_KIB = 8 * 1024;
    public static final int MIN_LOG_SEGMENT_KIB = 64;
    public static final int MAX_LOG_SEGMENT_KIB = 1024 * 1024;

    public NodeConfig {
        members = List.copyOf(members);
        if (snapshotThreshold < 1) {
            throw new IllegalArgumentException("snapshotThreshold must be positive: " + snapshotThreshold);
        }
        if (logSegmentKib < MIN_LOG_SEGMENT_KIB || logSegmentKib > MAX_LOG_SEGMENT_KIB) {
            throw new IllegalArgumentException("logSegmentKib out of range: " + logSegmentKib);
        }
    }

    /** A configuration with the default log segment size. */
    public NodeConfig(
            long nodeId,
            String clusterId,
            HostPort peerListen,
            HostPort clientListen,
            Path dataDir,
            LogLevel logLevel,
            List<ClusterMember> members,
            long snapshotThreshold) {
        this(nodeId, clusterId, peerListen, clientListen, dataDir, logLevel, members, snapshotThreshold, DEFAULT_LOG_SEGMENT_KIB);
    }

    /** A configuration with the default snapshot threshold and log segment size. */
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
