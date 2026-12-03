package dsoc.core.config;

import java.util.Objects;
import java.util.Optional;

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

    /** Parses {@code <id>@<host>:<port>}, as in a configuration's {@code member} lines. */
    public static Optional<ClusterMember> parse(String text) {
        final int at = text.indexOf('@');
        if (at < 0) {
            return Optional.empty();
        }
        final Optional<Long> id = Numbers.parseUnsigned(text.substring(0, at));
        final Optional<HostPort> address = HostPort.parse(text.substring(at + 1));
        if (id.isEmpty() || id.get() == 0 || address.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new ClusterMember(id.get(), address.get()));
    }

    @Override
    public String toString() {
        return id + "@" + peerAddress;
    }
}
