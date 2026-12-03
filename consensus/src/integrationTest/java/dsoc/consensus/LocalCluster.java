package dsoc.consensus;

import dsoc.consensus.logging.RatisLogging;
import dsoc.core.config.ClusterMember;
import dsoc.core.config.HostPort;
import dsoc.core.config.NodeConfig;
import dsoc.core.logging.LogLevel;
import dsoc.core.logging.Logger;
import dsoc.core.logging.StderrSink;
import dsoc.protocol.statemachine.v1.StateDigest;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.statemachine.StateMachine;
import org.apache.ratis.util.TimeDuration;

/** Ratis servers in one JVM, talking gRPC over loopback. */
final class LocalCluster implements AutoCloseable {

    /** Fast elections, so tests do not wait seconds for a leader. */
    static final ConsensusOptions FAST =
            ConsensusOptions.DEFAULTS.withElectionTimeouts(Duration.ofMillis(300), Duration.ofMillis(600));

    private final ConsensusOptions options;
    private final Path dataRoot;
    private final String clusterId;
    private final List<NodeConfig> configs = new ArrayList<>();
    private final Map<Long, ConsensusServer> servers = new HashMap<>();
    private final Map<Long, CoordinationStateMachine> stateMachines = new HashMap<>();
    private final List<RaftClient> clients = new ArrayList<>();

    LocalCluster(Path dataRoot, int size) throws IOException {
        this(dataRoot, size, FAST);
    }

    LocalCluster(Path dataRoot, int size, ConsensusOptions options) throws IOException {
        this.options = options;
        this.dataRoot = dataRoot;
        // Stopping servers makes Ratis log many expected warnings (cancelled streams, closed peers).
        RatisLogging.install(new StderrSink(), LogLevel.ERROR, "test");
        this.clusterId = "it-" + UUID.randomUUID();
        final List<ClusterMember> members = new ArrayList<>();
        final int[] ports = freePorts(size);
        for (int i = 0; i < size; i++) {
            members.add(new ClusterMember(i + 1, new HostPort("127.0.0.1", ports[i])));
        }
        for (final ClusterMember member : members) {
            configs.add(new NodeConfig(
                    member.id(),
                    clusterId,
                    member.peerAddress(),
                    new HostPort("127.0.0.1", 1), // Client port is unused until M6.
                    dataRoot.resolve("node" + member.id()),
                    LogLevel.INFO,
                    members));
        }
    }

    NodeConfig config(long nodeId) {
        return configs.get((int) nodeId - 1);
    }

    /**
     * Creates the configuration of a new node that is not yet a member: it lists every existing
     * member and itself, as an operator would configure a node joining the cluster. Format and
     * start it with {@link #start}, then add it with {@link MembershipAdmin}.
     */
    NodeConfig newMemberConfig() throws IOException {
        final long id = configs.size() + 1L;
        final List<ClusterMember> members = new ArrayList<>(configs.get(configs.size() - 1).members());
        final ClusterMember member = new ClusterMember(id, new HostPort("127.0.0.1", freePorts(1)[0]));
        members.add(member);
        final NodeConfig config = new NodeConfig(
                id, clusterId, member.peerAddress(), new HostPort("127.0.0.1", 1),
                dataRoot.resolve("node" + id), LogLevel.INFO, members);
        configs.add(config);
        return config;
    }

    List<Long> nodeIds() {
        return configs.stream().map(NodeConfig::nodeId).toList();
    }

    List<Long> running() {
        return List.copyOf(servers.keySet());
    }

    void startAll(boolean format) throws IOException {
        for (final long id : nodeIds()) {
            start(id, format);
        }
    }

    void start(long nodeId, boolean format) throws IOException {
        final CoordinationStateMachine stateMachine = new CoordinationStateMachine(Logger.disabled());
        start(nodeId, format, stateMachine);
        stateMachines.put(nodeId, stateMachine);
    }

    /** Starts a node with a custom state machine; {@link #digest} does not work for it. */
    void start(long nodeId, boolean format, StateMachine stateMachine) throws IOException {
        servers.put(nodeId, ConsensusServer.start(config(nodeId), options, stateMachine, format, Logger.disabled()));
    }

    void stop(long nodeId) throws IOException {
        final ConsensusServer server = servers.remove(nodeId);
        if (server != null) {
            server.close();
        }
    }

    ConsensusServer server(long nodeId) {
        return servers.get(nodeId);
    }

    CoordinationStateMachine stateMachine(long nodeId) {
        return stateMachines.get(nodeId);
    }

    /** This node's state digest, read directly from its state machine. */
    StateDigest digest(long nodeId) {
        try {
            return CoordinationMessages.queryResult(stateMachine(nodeId).query(CoordinationMessages.digest()).join())
                    .getStateDigest();
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    /** Waits until every running node has applied {@code lastCommandIndex} and all states are identical. */
    void awaitConverged(long lastCommandIndex) throws InterruptedException {
        eventually("all running nodes converge at command index " + lastCommandIndex, () -> {
            final List<StateDigest> digests = running().stream().map(this::digest).toList();
            return digests.stream().allMatch(d -> d.getLastCommandIndex() == lastCommandIndex)
                    && digests.stream().distinct().count() == 1;
        });
    }

    /** Snapshot data files (not MD5 or temporary files) in this node's state-machine directory. */
    List<String> snapshotFiles(long nodeId) throws IOException {
        final Path smDir = ConsensusServer.groupStorageDir(config(nodeId)).resolve("sm");
        if (!Files.isDirectory(smDir)) {
            return List.of();
        }
        try (Stream<Path> files = Files.list(smDir)) {
            return files.map(f -> f.getFileName().toString())
                    .filter(name -> name.matches("snapshot\\.\\d+_\\d+"))
                    .sorted()
                    .toList();
        }
    }

    /** The running node that currently believes it is leader, if exactly one does. */
    Optional<Long> leader() throws IOException {
        final List<Long> leaders = new ArrayList<>();
        for (final Map.Entry<Long, ConsensusServer> entry : servers.entrySet()) {
            if (entry.getValue().info().isLeader()) {
                leaders.add(entry.getKey());
            }
        }
        return leaders.size() == 1 ? Optional.of(leaders.get(0)) : Optional.empty();
    }

    long awaitLeader() throws IOException, InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (System.nanoTime() < deadline) {
            final Optional<Long> leader = leader();
            if (leader.isPresent()) {
                return leader.get();
            }
            Thread.sleep(20);
        }
        throw new AssertionError("no single leader elected within 15 s");
    }

    /** A client for the whole group. Retries for up to ~10 s, enough to ride out an election. */
    RaftClient client() {
        final RaftClient client = RaftClient.newBuilder()
                .setProperties(new RaftProperties())
                .setRaftGroup(ClusterGroup.group(configs.get(0)))
                .setRetryPolicy(RetryPolicies.retryUpToMaximumCountWithFixedSleep(
                        200, TimeDuration.valueOf(50, TimeUnit.MILLISECONDS)))
                .build();
        clients.add(client);
        return client;
    }

    interface Condition {
        boolean holds() throws Exception;
    }

    static void eventually(String what, Condition condition) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (true) {
            try {
                if (condition.holds()) {
                    return;
                }
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception notYet) {
                // Treated as "not yet".
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for: " + what);
            }
            Thread.sleep(20);
        }
    }

    @Override
    public void close() throws IOException {
        IOException failure = null;
        for (final RaftClient client : clients) {
            try {
                client.close();
            } catch (IOException e) {
                failure = e;
            }
        }
        for (final long id : running()) {
            try {
                stop(id);
            } catch (IOException e) {
                failure = e;
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private static int[] freePorts(int count) throws IOException {
        final List<ServerSocket> sockets = new ArrayList<>();
        try {
            final int[] ports = new int[count];
            for (int i = 0; i < count; i++) {
                final ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                sockets.add(socket);
                ports[i] = socket.getLocalPort();
            }
            return ports;
        } finally {
            for (final ServerSocket socket : sockets) {
                socket.close();
            }
        }
    }
}
