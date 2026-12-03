package dsoc.consensus;

import dsoc.core.config.ClusterMember;
import dsoc.core.config.NodeConfig;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.RaftClientConfigKeys;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.RaftConfigurationProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerProto;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.protocol.GroupInfoReply;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.SetConfigurationRequest;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.util.TimeDuration;

/**
 * Adds and removes members of the cluster's Raft group (ROADMAP M9), through Ratis's
 * {@code setConfiguration}: Raft's joint consensus, so the group is never without a majority of
 * both the old and the new member set during the change.
 *
 * <p>Changes are compare-and-set: each is proposed against the configuration just read from the
 * leader, and Ratis rejects it if the configuration changed in between; it is then re-read and
 * retried. So two operators cannot silently undo each other's changes.
 *
 * <p>Adding a member waits while the leader brings it up to date (from the log, or by sending a
 * snapshot if the log it needs was purged) before the configuration switches. The new node must
 * already be running, formatted with a configuration that lists the new member set. The current
 * configuration is stored by Ratis apart from the log, so it survives log purging and restarts;
 * nodes' configuration files are only used when their storage is formatted.
 *
 * <p>Thread-safe; one change at a time per instance is enough in practice.
 */
public final class MembershipAdmin implements AutoCloseable {

    private static final int MAX_ATTEMPTS = 10;

    private final RaftGroup bootstrap;
    private final RaftClient client;

    /** Reaches the group through the members listed in {@code config}. */
    public MembershipAdmin(NodeConfig config) {
        this.bootstrap = ClusterGroup.group(config);
        final RaftProperties properties = new RaftProperties();
        // A configuration change waits for a new member to catch up, which can take a while.
        RaftClientConfigKeys.Rpc.setRequestTimeout(properties, TimeDuration.valueOf(120, TimeUnit.SECONDS));
        this.client = RaftClient.newBuilder()
                .setProperties(properties)
                .setRaftGroup(bootstrap)
                .setRetryPolicy(RetryPolicies.retryUpToMaximumCountWithFixedSleep(
                        30, TimeDuration.valueOf(200, TimeUnit.MILLISECONDS)))
                .build();
    }

    /** The group's current members, as the leader (or else any reachable member) sees them. */
    public List<ClusterMember> members() throws IOException {
        return toMembers(currentPeers());
    }

    /**
     * Adds {@code member}; returns false if it was already a member.
     *
     * @throws IOException if the change failed (for example, the new node is not running)
     */
    public boolean add(ClusterMember member) throws IOException {
        for (int attempt = 1; ; attempt++) {
            final List<RaftPeer> current = currentPeers();
            if (current.stream().anyMatch(peer -> peer.getId().equals(ClusterGroup.peerId(member.id())))) {
                return false;
            }
            final List<RaftPeer> next = new ArrayList<>(current);
            next.add(ClusterGroup.peer(member));
            if (change(current, next, attempt)) {
                return true;
            }
        }
    }

    /** Removes the member with {@code nodeId}; returns false if it was not a member. */
    public boolean remove(long nodeId) throws IOException {
        for (int attempt = 1; ; attempt++) {
            final List<RaftPeer> current = currentPeers();
            final List<RaftPeer> next = current.stream()
                    .filter(peer -> !peer.getId().equals(ClusterGroup.peerId(nodeId)))
                    .toList();
            if (next.size() == current.size()) {
                return false;
            }
            if (next.isEmpty()) {
                throw new IllegalArgumentException("cannot remove the last member");
            }
            if (change(current, next, attempt)) {
                return true;
            }
        }
    }

    @Override
    public void close() throws IOException {
        client.close();
    }

    /** Proposes {@code next} against {@code current}; false if the configuration changed meanwhile. */
    private boolean change(List<RaftPeer> current, List<RaftPeer> next, int attempt) throws IOException {
        final RaftClientReply reply = client.admin().setConfiguration(SetConfigurationRequest.Arguments.newBuilder()
                .setServersInCurrentConf(current)
                .setServersInNewConf(next)
                .setMode(SetConfigurationRequest.Mode.COMPARE_AND_SET)
                .build());
        if (reply.isSuccess()) {
            return true;
        }
        if (attempt >= MAX_ATTEMPTS) {
            throw new IOException("configuration change failed after " + attempt + " attempts: " + reply.getException());
        }
        return false; // Most likely the configuration changed meanwhile: re-read and retry.
    }

    private List<RaftPeer> currentPeers() throws IOException {
        Optional<RaftConfigurationProto> fallback = Optional.empty();
        IOException failure = null;
        for (final RaftPeer peer : bootstrap.getPeers()) {
            try {
                final GroupInfoReply info = client.getGroupManagementApi(peer.getId()).info(bootstrap.getGroupId());
                final Optional<RaftConfigurationProto> conf = info.getConf();
                if (conf.isPresent() && info.getRoleInfoProto().getRole() == RaftPeerRole.LEADER) {
                    return toPeers(conf.get());
                }
                if (fallback.isEmpty()) {
                    fallback = conf;
                }
            } catch (IOException e) {
                failure = e;
            } catch (RuntimeException e) {
                // A member that is down can surface as an unchecked gRPC exception: try the next one.
                failure = new IOException(e);
            }
        }
        if (fallback.isPresent()) {
            return toPeers(fallback.get());
        }
        throw failure != null ? failure : new IOException("no member answered");
    }

    private static List<RaftPeer> toPeers(RaftConfigurationProto conf) {
        return conf.getPeersList().stream()
                .map(p -> RaftPeer.newBuilder().setId(p.getId().toStringUtf8()).setAddress(p.getAddress()).build())
                .sorted(Comparator.comparing(p -> p.getId().toString()))
                .toList();
    }

    private static List<ClusterMember> toMembers(List<RaftPeer> peers) {
        final List<ClusterMember> members = new ArrayList<>();
        for (final RaftPeer peer : peers) {
            final RaftPeerProto proto = peer.getRaftPeerProto();
            members.add(ClusterMember.parse(proto.getId().toStringUtf8() + "@" + proto.getAddress())
                    .orElseThrow(() -> new IllegalStateException("unexpected Raft peer " + proto)));
        }
        members.sort(Comparator.comparingLong(ClusterMember::id));
        return List.copyOf(members);
    }
}
