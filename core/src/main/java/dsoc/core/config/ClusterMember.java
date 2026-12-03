package dsoc.core.config;

import java.util.Objects;

/**
 * A member of the cluster.
 *
 * @param id positive node ID (0 is reserved to mean "no node")
 * @param peerAddress the address other members dial to reach this node
 */
public record ClusterMember(long id, HostPort peerAddress) {

    public ClusterMember {
        if (id <= 0) {
            throw new IllegalArgumentException("member id must be positive: " + id);
        }
        Objects.requireNonNull(peerAddress, "peerAddress");
    }
}
