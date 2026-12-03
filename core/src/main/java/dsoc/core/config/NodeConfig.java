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
 */
public record NodeConfig(
        long nodeId,
        String clusterId,
        HostPort peerListen,
        HostPort clientListen,
        Path dataDir,
        LogLevel logLevel,
        List<ClusterMember> members) {

    public NodeConfig {
        members = List.copyOf(members);
    }
}
