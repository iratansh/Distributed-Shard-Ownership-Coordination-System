package dsoc.chaos.cluster;

import dsoc.client.DsocClient;
import dsoc.consensus.ClusterGroup;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.RaftClientConfigKeys;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.proto.RaftProtos.RaftPeerRole;
import org.apache.ratis.proto.RaftProtos.RoleInfoProto;
import org.apache.ratis.protocol.GroupInfoReply;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.retry.RetryPolicy;
import org.apache.ratis.util.TimeDuration;

/**
 * A cluster of {@code dsoc-node} processes, one per Docker container, on a private Docker network,
 * with fault injection (ROADMAP M5).
 *
 * <ul>
 *   <li>Containers run {@code sleep infinity}; node processes are started inside them with {@code
 *       docker exec}, so a node can be killed, paused and restarted while its container, its data
 *       and its network rules stay in place.
 *   <li>Nodes reach each other by container name. Clients on the host reach each node through a
 *       published port, so partitions between nodes do not cut clients off: a client can still
 *       reach a leader stranded in a minority partition, which is the interesting case.
 *   <li>Partitions are {@code iptables} rules dropping traffic between node IPs; delay and loss are
 *       {@code tc netem} on each container's interface. Containers need {@code NET_ADMIN}.
 *   <li>Data lives in each container's file system (Linux, unlike a macOS host). Node logs are
 *       written to {@code workDir} through a bind mount.
 * </ul>
 *
 * <p>Not thread-safe except where noted: one thread (the test or the nemesis) drives faults, while
 * clients from {@link #client} may be used concurrently.
 */
public final class DockerCluster implements AutoCloseable {

    public static final String IMAGE = "dsoc-dev:latest";
    private static final int PEER_PORT = 7001;
    private static final int CLIENT_PORT = 7002;
    private static final String NODE_MAIN = "dsoc.node.Main";

    private final Path workDir;
    private final int size;
    private final String name;
    private final String network;
    private final Map<Long, String> ips = new HashMap<>();
    private final Map<Long, Integer> hostPorts = new HashMap<>();
    private final Map<Long, InetSocketAddress> clientAddresses = new TreeMap<>();
    private String clusterId;
    private final RaftGroup clientGroup;
    private final List<RaftClient> clients = new ArrayList<>();
    private RaftClient probe;
    private int launches;

    /**
     * Creates the network and containers, and writes node configurations. Nodes are not started.
     *
     * @param sourceDir the repository root (for the image's Dockerfile)
     * @param nodeInstall the {@code dsoc-node} installation ({@code node/build/install/dsoc-node})
     * @param workDir a host directory for configurations and node logs
     */
    public DockerCluster(Path sourceDir, Path nodeInstall, Path workDir, int size, long snapshotThreshold) throws IOException {
        this.workDir = workDir.toAbsolutePath();
        this.size = size;
        this.name = "dsoc-chaos-" + HexFormat.of().toHexDigits(ThreadLocalRandom.current().nextInt());
        this.network = name;
        Files.createDirectories(this.workDir);
        try {
            this.clientGroup = setUp(sourceDir, nodeInstall, snapshotThreshold);
        } catch (IOException | RuntimeException e) {
            try {
                close();
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    private RaftGroup setUp(Path sourceDir, Path nodeInstall, long snapshotThreshold) throws IOException {
        // Cached layers make this fast when the Dockerfile has not changed.
        Docker.check(900, "build", "-q", "-t", IMAGE,
                "-f", sourceDir.resolve("deployment/docker/dev.Dockerfile").toString(),
                sourceDir.resolve("deployment/docker").toString());
        Docker.check(60, "network", "create", network);

        clusterId = "chaos-" + UUID.randomUUID();
        final StringBuilder members = new StringBuilder();
        for (long id = 1; id <= size; id++) {
            members.append("member = ").append(id).append('@').append(host(id)).append(':').append(PEER_PORT).append('\n');
        }
        final List<RaftPeer> clientPeers = new ArrayList<>();
        for (long id = 1; id <= size; id++) {
            final String config = "node_id = " + id + "\n"
                    + "cluster_id = " + clusterId + "\n"
                    + "peer_listen = 0.0.0.0:" + PEER_PORT + "\n"
                    + "client_listen = 0.0.0.0:" + CLIENT_PORT + "\n"
                    + "data_dir = /data/" + host(id) + "\n"
                    + "log_level = info\n"
                    + "snapshot_threshold = " + snapshotThreshold + "\n"
                    + members;
            Files.writeString(this.workDir.resolve(host(id) + ".conf"), config);

            Docker.check(120, "run", "-d", "--init",
                    "--name", container(id),
                    "--hostname", host(id),
                    "--network", network,
                    "--network-alias", host(id),
                    "--cap-add", "NET_ADMIN",
                    "-p", "127.0.0.1::" + PEER_PORT,
                    "-p", "127.0.0.1::" + CLIENT_PORT,
                    "-v", nodeInstall.toAbsolutePath() + ":/opt/dsoc:ro",
                    "-v", this.workDir + ":/work",
                    IMAGE, "sleep", "infinity");
            ips.put(id, Docker.check(30, "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", container(id)));
            final String mapping = Docker.check(30, "port", container(id), PEER_PORT + "/tcp").lines().findFirst().orElseThrow();
            hostPorts.put(id, Integer.parseInt(mapping.substring(mapping.lastIndexOf(':') + 1)));
            final String clientMapping = Docker.check(30, "port", container(id), CLIENT_PORT + "/tcp").lines().findFirst().orElseThrow();
            clientAddresses.put(id, new InetSocketAddress(
                    InetAddress.getByAddress(new byte[] {127, 0, 0, 1}),
                    Integer.parseInt(clientMapping.substring(clientMapping.lastIndexOf(':') + 1))));
            clientPeers.add(RaftPeer.newBuilder()
                    .setId(ClusterGroup.peerId(id))
                    .setAddress("127.0.0.1:" + hostPorts.get(id))
                    .build());
        }
        // Same group and peer IDs as the nodes use, but with addresses reachable from the host.
        return RaftGroup.valueOf(ClusterGroup.groupId(clusterId), clientPeers);
    }

    /** Whether Docker is available for these tests. */
    public static boolean dockerAvailable() {
        return Docker.available();
    }

    public int size() {
        return size;
    }

    public List<Long> nodeIds() {
        final List<Long> ids = new ArrayList<>();
        for (long id = 1; id <= size; id++) {
            ids.add(id);
        }
        return ids;
    }

    /** Starts node {@code id}'s process; {@code format} only on its first start. */
    public void start(long id, boolean format) throws IOException {
        final String log = String.format("/work/%s-%02d.log", host(id), ++launches);
        final String command = "exec /opt/dsoc/bin/dsoc-node --config /work/" + host(id) + ".conf"
                + (format ? " --format" : "") + " > " + log + " 2>&1";
        Docker.check(30, "exec", "-d", "-e", "DSOC_NODE_OPTS=-ea -Xmx384m", container(id), "sh", "-c", command);
    }

    /** SIGKILLs node {@code id}'s process and waits until it is gone. */
    public void kill(long id) throws IOException, InterruptedException {
        Docker.run(30, "exec", container(id), "pkill", "-KILL", "-f", NODE_MAIN);
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (isRunning(id)) {
            if (System.nanoTime() > deadline) {
                throw new IOException("node " + id + " still running after SIGKILL");
            }
            Thread.sleep(50);
        }
    }

    public boolean isRunning(long id) throws IOException {
        return Docker.run(30, "exec", container(id), "pgrep", "-f", NODE_MAIN).ok();
    }

    /** SIGSTOPs node {@code id}'s process: it stops running but keeps its sockets, like a long GC pause. */
    public void pause(long id) throws IOException {
        Docker.check(30, "exec", container(id), "pkill", "-STOP", "-f", NODE_MAIN);
    }

    public void resume(long id) throws IOException {
        Docker.run(30, "exec", container(id), "pkill", "-CONT", "-f", NODE_MAIN);
    }

    /** Drops all traffic between {@code side} and the other nodes, in both directions. */
    public void partition(Set<Long> side) throws IOException {
        for (final long a : nodeIds()) {
            for (final long b : nodeIds()) {
                if (side.contains(a) != side.contains(b)) {
                    Docker.check(30, "exec", container(a), "iptables", "-A", "INPUT", "-s", ips.get(b), "-j", "DROP");
                }
            }
        }
    }

    /**
     * Cuts node {@code id} off from clients but not from its peers (ROADMAP M9): drops incoming
     * traffic to its client port. Clients must use other nodes until {@link #heal}.
     */
    public void isolateFromClients(long id) throws IOException {
        Docker.check(30, "exec", container(id), "iptables", "-A", "INPUT", "-p", "tcp",
                "--dport", Integer.toString(CLIENT_PORT), "-j", "DROP");
    }

    /** Adds delay, jitter and packet loss to every node's outgoing traffic. */
    public void degradeNetwork(int delayMillis, int jitterMillis, int lossPercent) throws IOException {
        for (final long id : nodeIds()) {
            Docker.check(30, "exec", container(id), "tc", "qdisc", "replace", "dev", "eth0", "root", "netem",
                    "delay", delayMillis + "ms", jitterMillis + "ms", "loss", lossPercent + "%");
        }
    }

    /** Removes partitions and network degradation, and resumes paused nodes. */
    public void heal() throws IOException {
        for (final long id : nodeIds()) {
            Docker.check(30, "exec", container(id), "iptables", "-F", "INPUT");
            Docker.run(30, "exec", container(id), "tc", "qdisc", "del", "dev", "eth0", "root");
            resume(id);
        }
    }

    /** A client of the cluster's client API (ROADMAP M6), through the published client ports. Thread-safe. */
    public DsocClient dsocClient(DsocClient.Options options) {
        return new DsocClient(clusterId, clientAddresses, options);
    }

    /**
     * A Ratis client for the whole group, bypassing the client API (for digests and negative
     * controls). Each attempt times out after 2 s and is retried up to 15 times
     * (Ratis reuses the call ID, so retries are deduplicated by its retry cache). Thread-safe.
     */
    public synchronized RaftClient client() {
        final RaftProperties properties = new RaftProperties();
        RaftClientConfigKeys.Rpc.setRequestTimeout(properties, TimeDuration.valueOf(2, TimeUnit.SECONDS));
        final RetryPolicy retry = RetryPolicies.retryUpToMaximumCountWithFixedSleep(15, TimeDuration.valueOf(100, TimeUnit.MILLISECONDS));
        final RaftClient client = RaftClient.newBuilder()
                .setProperties(properties)
                .setRaftGroup(clientGroup)
                .setRetryPolicy(retry)
                .build();
        clients.add(client);
        return client;
    }

    /**
     * The node that reports itself leader in the highest term, if any answers. During a partition
     * a deposed leader may still report itself leader in an older term. Asks each node once, with
     * a 1 s timeout and no retries, so a paused node does not stall the caller.
     */
    public Optional<Long> leader() {
        final RaftClient client = probe();
        long best = -1;
        long bestTerm = -1;
        for (final long id : nodeIds()) {
            try {
                final GroupInfoReply info = client.getGroupManagementApi(ClusterGroup.peerId(id)).info(clientGroup.getGroupId());
                final RoleInfoProto role = info.getRoleInfoProto();
                if (role.getRole() == RaftPeerRole.LEADER) {
                    final long term = role.getLeaderInfo().getTerm();
                    if (term > bestTerm) {
                        best = id;
                        bestTerm = term;
                    }
                }
            } catch (IOException | RuntimeException unreachable) {
                // Down, paused or partitioned from the host: not a candidate.
            }
        }
        return best < 0 ? Optional.empty() : Optional.of(best);
    }

    /** Waits until some node reports itself leader; returns it. */
    public long awaitLeader(long timeoutSeconds) throws InterruptedException, IOException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (true) {
            final Optional<Long> leader = leader();
            if (leader.isPresent()) {
                return leader.get();
            }
            if (System.nanoTime() > deadline) {
                throw new IOException("no leader elected within " + timeoutSeconds + " s");
            }
            Thread.sleep(200);
        }
    }

    private synchronized RaftClient probe() {
        if (probe == null) {
            final RaftProperties properties = new RaftProperties();
            RaftClientConfigKeys.Rpc.setRequestTimeout(properties, TimeDuration.valueOf(1, TimeUnit.SECONDS));
            probe = RaftClient.newBuilder()
                    .setProperties(properties)
                    .setRaftGroup(clientGroup)
                    .setRetryPolicy(RetryPolicies.noRetry())
                    .build();
            clients.add(probe);
        }
        return probe;
    }

    public static RaftPeerId peerId(long id) {
        return ClusterGroup.peerId(id);
    }

    /** Every node log, concatenated in launch order. */
    public String logs() throws IOException {
        final StringBuilder out = new StringBuilder();
        try (Stream<Path> files = Files.list(workDir)) {
            for (final Path file : files.filter(f -> f.toString().endsWith(".log")).sorted().toList()) {
                out.append("==== ").append(file.getFileName()).append('\n');
                out.append(Files.readString(file, StandardCharsets.UTF_8));
            }
        }
        return out.toString();
    }

    public Path workDir() {
        return workDir;
    }

    /**
     * Closes clients and removes the containers and network. A slow Docker daemon does not fail
     * the test: removal is retried, and if it still fails a warning names what to remove by hand.
     */
    @Override
    public void close() throws IOException {
        for (final RaftClient client : clients) {
            client.close();
        }
        for (long id = 1; id <= size; id++) {
            removeQuietly("rm", "-f", container(id));
        }
        removeQuietly("network", "rm", network);
    }

    private static void removeQuietly(String... args) {
        for (int attempt = 1; attempt <= 2; attempt++) {
            try {
                if (Docker.run(120, args).ok()) {
                    return;
                }
            } catch (IOException e) {
                // Retry once, then warn.
            }
        }
        System.err.println("WARNING: could not clean up; run: docker " + String.join(" ", args));
    }

    private String container(long id) {
        return name + "-" + host(id);
    }

    private static String host(long id) {
        return "n" + id;
    }
}
