package dsoc.consensus;

import dsoc.core.config.NodeConfig;
import dsoc.core.logging.Logger;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.DivisionInfo;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.StateMachine;

/**
 * This node's member of the cluster's Raft group, run by Apache Ratis (ADR-0005).
 *
 * <p><b>Storage formatting is explicit.</b> Raft's safety depends on each member remembering its
 * term, vote and log across restarts. A member whose storage silently started empty (a wiped or
 * mis-mounted disk) could vote a second time in a term it already voted in and help elect a leader
 * that lacks committed entries. So the server refuses to start without existing storage unless
 * {@code format} is true, and refuses to format over existing storage. Format only a node that is
 * joining a brand-new cluster. Replacing a member that lost its disk needs a membership change
 * (ROADMAP M9).
 *
 * <p>Thread-safe: the methods delegate to Ratis, which synchronizes internally.
 */
public final class ConsensusServer implements AutoCloseable {

    private final RaftServer server;
    private final RaftGroupId groupId;
    private final Logger log;

    private ConsensusServer(RaftServer server, RaftGroupId groupId, Logger log) {
        this.server = server;
        this.groupId = groupId;
        this.log = log;
    }

    /**
     * Starts the Ratis server for {@code config}'s node.
     *
     * @param format create new, empty Raft storage. Must be true exactly once in a node's life.
     * @throws IllegalStateException if the storage state does not match {@code format}, or the
     *     Ratis properties are unsafe
     * @throws IOException if Ratis cannot start (for example, the peer port is in use)
     */
    public static ConsensusServer start(
            NodeConfig config, ConsensusOptions options, StateMachine stateMachine, boolean format, Logger log)
            throws IOException {
        final RaftProperties properties = RatisProperties.forNode(config, options);
        RatisProperties.requireSafe(properties);

        final RaftGroup group = ClusterGroup.group(config);
        final Path groupDir = groupStorageDir(config);
        final boolean exists = Files.exists(groupDir);
        if (format && exists) {
            throw new IllegalStateException(
                    "refusing to format: Raft storage already exists at " + groupDir
                            + " (start without --format to recover it)");
        }
        if (!format && !exists) {
            throw new IllegalStateException(
                    "no Raft storage at " + groupDir
                            + "; start with --format only if this node is joining a brand-new cluster");
        }

        final RaftPeerId self = ClusterGroup.peerId(config.nodeId());
        log.info(
                "{} Raft storage at {}, group {}, listening on {}",
                format ? "formatting" : "recovering",
                groupDir,
                group.getGroupId().getUuid(),
                config.peerListen());

        final RaftServer server = RaftServer.newBuilder()
                .setServerId(self)
                .setGroup(group)
                .setProperties(properties)
                .setStateMachine(stateMachine)
                .setOption(format ? RaftStorage.StartupOption.FORMAT : RaftStorage.StartupOption.RECOVER)
                .build();
        try {
            server.start();
        } catch (IOException | RuntimeException e) {
            closeQuietly(server, e);
            throw e;
        }
        return new ConsensusServer(server, group.getGroupId(), log);
    }

    /** Where Ratis keeps this cluster's group storage: {@code <data_dir>/ratis/<group-uuid>}. */
    public static Path groupStorageDir(NodeConfig config) {
        return RatisProperties.storageRoot(config)
                .resolve(ClusterGroup.groupId(config.clusterId()).getUuid().toString());
    }

    public RaftPeerId peerId() {
        return server.getId();
    }

    public RaftGroupId groupId() {
        return groupId;
    }

    /** Current role, term, leader and applied index of this member. */
    public DivisionInfo info() throws IOException {
        return server.getDivision(groupId).getInfo();
    }

    /** First index still in this member's Raft log; entries before it were purged after a snapshot. */
    public long logStartIndex() throws IOException {
        return server.getDivision(groupId).getRaftLog().getStartIndex();
    }

    @Override
    public void close() throws IOException {
        log.info("stopping Raft server");
        server.close();
    }

    private static void closeQuietly(RaftServer server, Exception primary) {
        try {
            server.close();
        } catch (IOException | RuntimeException e) {
            primary.addSuppressed(e);
        }
    }
}
