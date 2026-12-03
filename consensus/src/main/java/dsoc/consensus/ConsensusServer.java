package dsoc.consensus;

import dsoc.core.config.NodeConfig;
import dsoc.core.logging.Logger;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.RoleInfoProto;
import org.apache.ratis.proto.RaftProtos.ServerRpcProto;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.DivisionInfo;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.util.LifeCycle;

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
 * <p><b>Unexpected member shutdown.</b> Ratis closes this node's group member, but not the
 * server or the process, when it hits an error it cannot recover from: for example when the state
 * machine fails to apply an entry or to write a snapshot. A process whose member has stopped still
 * looks alive to a supervisor but takes no part in the cluster. Ratis does not notify the state
 * machine in that case, so a watchdog thread checks the member's lifecycle every {@link
 * #WATCHDOG_PERIOD_MS} ms and completes {@link #stoppedUnexpectedly()}; the node then exits so it
 * can be restarted (ROADMAP M5).
 *
 * <p>Thread-safe: the methods delegate to Ratis, which synchronizes internally. The watchdog thread
 * only reads the member's lifecycle state and completes a future.
 */
public final class ConsensusServer implements AutoCloseable {

    static final long WATCHDOG_PERIOD_MS = 500;

    private final RaftServer server;
    private final RaftGroupId groupId;
    private final Logger log;
    private final CompletableFuture<String> stoppedUnexpectedly = new CompletableFuture<>();
    // Requests submitted through submit() use one client ID and unique call IDs, so Ratis's retry
    // cache never treats two of them as the same request; deduplication is done by client
    // sessions in the state machine (ROADMAP M6).
    private final ClientId clientId = ClientId.randomId();
    private final AtomicLong callIds = new AtomicLong();
    private final ScheduledExecutorService watchdog;
    private volatile boolean closing;

    private ConsensusServer(RaftServer server, RaftGroupId groupId, Logger log) {
        this.server = server;
        this.groupId = groupId;
        this.log = log;
        this.watchdog = Executors.newSingleThreadScheduledExecutor(runnable -> {
            final Thread thread = new Thread(runnable, "dsoc-member-watchdog");
            thread.setDaemon(true);
            return thread;
        });
        // checkMember catches its own exceptions, so the periodic task is never cancelled by one.
        var _ = watchdog.scheduleWithFixedDelay(
                this::checkMember, WATCHDOG_PERIOD_MS, WATCHDOG_PERIOD_MS, TimeUnit.MILLISECONDS);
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

    /**
     * Submits a request to this node's member: a command, which goes through the Raft log, or a
     * linearizable read (ReadIndex). If this member is not the leader, the reply carries a {@code
     * NotLeaderException} with the leader it knows of. Thread-safe; never blocks.
     */
    public CompletableFuture<RaftClientReply> submit(Message message, boolean readOnly) {
        final RaftClientRequest request = RaftClientRequest.newBuilder()
                .setClientId(clientId)
                .setServerId(server.getId())
                .setGroupId(groupId)
                .setCallId(callIds.incrementAndGet())
                .setMessage(message)
                .setType(readOnly ? RaftClientRequest.readRequestType() : RaftClientRequest.writeRequestType())
                .build();
        try {
            return server.submitClientRequestAsync(request);
        } catch (IOException | RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * How recently a peer was heard from, as this member sees it: on the leader, each follower's
     * last reply; on a follower, the leader's last request. Failure <em>suspicion</em> only: a
     * large value means slow or unreachable, not crashed (ADR-0011, ROADMAP D5).
     *
     * @param nodeId the peer
     * @param lastContactMs milliseconds since the last successful exchange
     */
    public record PeerContact(long nodeId, long lastContactMs) {}

    /**
     * This member's view of the group (not linearizable; for monitoring and diagnosis).
     *
     * @param nodeId this node
     * @param role {@code LEADER}, {@code FOLLOWER}, {@code CANDIDATE} or another Ratis role
     * @param term the current term
     * @param leaderId the leader this member knows of, or 0
     * @param appliedIndex the last log index applied to the state machine
     * @param contacts per-peer contact times (followers, on the leader; the leader, on a follower)
     */
    public record Status(long nodeId, String role, long term, long leaderId, long appliedIndex, List<PeerContact> contacts) {}

    /** This member's role, term, leader and per-peer contact times. */
    public Status status() throws IOException {
        final DivisionInfo info = info();
        final RoleInfoProto role = info.getRoleInfoProto();
        final List<PeerContact> contacts = new ArrayList<>();
        if (role.hasLeaderInfo()) {
            for (final ServerRpcProto follower : role.getLeaderInfo().getFollowerInfoList()) {
                contacts.add(contact(follower));
            }
        } else if (role.hasFollowerInfo() && role.getFollowerInfo().hasLeaderInfo()) {
            contacts.add(contact(role.getFollowerInfo().getLeaderInfo()));
        }
        return new Status(
                parseNodeId(server.getId().toString()),
                role.getRole().name(),
                info.getCurrentTerm(),
                info.getLeaderId() == null ? 0 : parseNodeId(info.getLeaderId().toString()),
                info.getLastAppliedIndex(),
                List.copyOf(contacts));
    }

    private static PeerContact contact(ServerRpcProto peer) {
        return new PeerContact(parseNodeId(peer.getId().getId().toStringUtf8()), peer.getLastRpcElapsedTimeMs());
    }

    private static long parseNodeId(String peerId) {
        try {
            return Long.parseLong(peerId);
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    /**
     * Whether this node is in its member's latest known group configuration. False once the
     * node has been removed from the group (ROADMAP M9). Also true when the member cannot be
     * read, so that a failure is not mistaken for a removal.
     */
    public boolean isMember() {
        try {
            // Current peers: in a joint configuration, the new member set (a removed node is not in it).
            return server.getDivision(groupId).getRaftConf().getCurrentPeers().stream()
                    .anyMatch(peer -> peer.getId().equals(server.getId()));
        } catch (IOException | RuntimeException e) {
            return true;
        }
    }

    /** First index still in this member's Raft log; entries before it were purged after a snapshot. */
    public long logStartIndex() throws IOException {
        return server.getDivision(groupId).getRaftLog().getStartIndex();
    }

    /**
     * Completes, with a reason, if this node's Raft member stops without {@link #close} being
     * called. Never completes otherwise.
     */
    public CompletableFuture<String> stoppedUnexpectedly() {
        return stoppedUnexpectedly;
    }

    private void checkMember() {
        if (closing || stoppedUnexpectedly.isDone()) {
            return;
        }
        String reason = null;
        try {
            final LifeCycle.State state = server.getDivision(groupId).getInfo().getLifeCycleState();
            if (state.isClosingOrClosed() || state == LifeCycle.State.EXCEPTION) {
                reason = "Raft member is " + state;
            }
        } catch (IOException | RuntimeException e) {
            reason = "Raft member is unavailable: " + e.getMessage();
        }
        if (reason != null && !closing) {
            log.error("{}; it stopped without a shutdown request", reason);
            stoppedUnexpectedly.complete(reason);
            watchdog.shutdown();
        }
    }

    @Override
    public void close() throws IOException {
        closing = true;
        watchdog.shutdownNow();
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
