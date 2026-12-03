package dsoc.consensus;

import dsoc.core.config.ClusterMember;
import dsoc.core.config.NodeConfig;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;

/**
 * Maps the node configuration onto Ratis identities (ADR-0005).
 *
 * <ul>
 *   <li>One Raft group per cluster. Its ID is a name-based UUID of {@code cluster_id}, so every
 *       node derives the same ID without coordination, and nodes configured for different
 *       clusters can never join each other's group.
 *   <li>A peer's ID is its decimal {@code node_id}.
 *   <li>A peer's address is its {@code member} address, the one other nodes dial.
 * </ul>
 */
public final class ClusterGroup {

    private ClusterGroup() {}

    public static RaftGroupId groupId(String clusterId) {
        return RaftGroupId.valueOf(UUID.nameUUIDFromBytes(clusterId.getBytes(StandardCharsets.UTF_8)));
    }

    public static RaftPeerId peerId(long nodeId) {
        return RaftPeerId.valueOf(Long.toString(nodeId));
    }

    public static RaftPeer peer(ClusterMember member) {
        return RaftPeer.newBuilder()
                .setId(peerId(member.id()))
                .setAddress(member.peerAddress().toString())
                .build();
    }

    /** The group of every configured member, including this node. */
    public static RaftGroup group(NodeConfig config) {
        final List<RaftPeer> peers =
                config.members().stream().map(ClusterGroup::peer).toList();
        return RaftGroup.valueOf(groupId(config.clusterId()), peers);
    }
}
