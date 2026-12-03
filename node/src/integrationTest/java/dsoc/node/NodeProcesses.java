package dsoc.node;

import dsoc.consensus.ClusterGroup;
import dsoc.core.config.ConfigException;
import dsoc.core.config.ConfigParser;
import dsoc.core.config.NodeConfig;
import java.io.IOException;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.util.TimeDuration;

/**
 * Runs {@code dsoc-node} as separate JVM processes on loopback, one per configured member, with
 * the classpath Gradle passes in {@code dsoc.node.classpath}.
 */
final class NodeProcesses implements AutoCloseable {

    private final Path dir;
    private final String clusterId = "it-" + UUID.randomUUID();
    private final String extraConfig;
    private final StringBuilder members = new StringBuilder();
    private int size;
    private final Map<Long, Process> processes = new HashMap<>();
    private final Map<Long, Path> launchLogs = new HashMap<>();
    private final List<RaftClient> clients = new ArrayList<>();
    private int launches;

    NodeProcesses(Path dir, int size) throws IOException {
        this(dir, size, 10_000);
    }

    NodeProcesses(Path dir, int size, long snapshotThreshold) throws IOException {
        this(dir, size, "snapshot_threshold = " + snapshotThreshold + "\n");
    }

    /** @param extraConfig configuration lines added to every node's file */
    NodeProcesses(Path dir, int size, String extraConfig) throws IOException {
        this.dir = dir;
        this.size = size;
        this.extraConfig = extraConfig;
        final int[] ports = freePorts(2 * size);
        for (int id = 1; id <= size; id++) {
            members.append("member = ").append(id).append("@127.0.0.1:").append(ports[id - 1]).append('\n');
        }
        for (int id = 1; id <= size; id++) {
            writeConfig(id, ports[id - 1], ports[size + id - 1]);
        }
    }

    /**
     * Writes the configuration of a new node that is not yet a member: it lists the existing
     * members and itself, as for a node joining the cluster. Returns its ID; start it with
     * {@code format}, then add it with {@code MembershipAdmin}.
     */
    synchronized long addNodeConfig() throws IOException {
        final long id = ++size;
        final int[] ports = freePorts(2);
        members.append("member = ").append(id).append("@127.0.0.1:").append(ports[0]).append('\n');
        writeConfig(id, ports[0], ports[1]);
        return id;
    }

    private void writeConfig(long id, int peerPort, int clientPort) throws IOException {
        final String config = "node_id = " + id + "\n"
                + "cluster_id = " + clusterId + "\n"
                + "peer_listen = 127.0.0.1:" + peerPort + "\n"
                + "client_listen = 127.0.0.1:" + clientPort + "\n"
                + "data_dir = " + dir.resolve("data" + id) + "\n"
                + "log_level = info\n"
                + extraConfig
                + members;
        Files.writeString(configPath(id), config);
    }

    Path configPath(long nodeId) {
        return dir.resolve("node" + nodeId + ".conf");
    }

    NodeConfig config(long nodeId) throws ConfigException {
        return ConfigParser.load(configPath(nodeId));
    }

    void startAll(boolean format) throws IOException {
        for (long id = 1; id <= size; id++) {
            start(id, format);
        }
    }

    /** Launches node {@code nodeId}; its output goes to a log file in the test directory. */
    synchronized Process start(long nodeId, boolean format) throws IOException {
        final String java = ProcessHandle.current().info().command().orElseThrow();
        final String classpath = System.getProperty("dsoc.node.classpath");
        if (classpath == null) {
            throw new IllegalStateException("dsoc.node.classpath is not set (run through Gradle)");
        }
        final List<String> command = new ArrayList<>(List.of(
                java, "-ea", "--sun-misc-unsafe-memory-access=allow",
                "-cp", classpath, "dsoc.node.Main",
                "--config", configPath(nodeId).toString()));
        if (format) {
            command.add("--format");
        }
        final Path log = dir.resolve(String.format("node%d-%02d.log", nodeId, ++launches));
        final Process process = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(log.toFile())
                .start();
        processes.put(nodeId, process);
        launchLogs.put(nodeId, log);
        return process;
    }

    /** Waits until the latest launch of {@code nodeId} logs that it is running. */
    void awaitRunning(long nodeId, long timeoutSeconds) throws IOException, InterruptedException {
        final Path log;
        synchronized (this) {
            log = launchLogs.get(nodeId);
        }
        final String running = "node" + nodeId + ": state RUNNING";
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (!Files.readString(log, StandardCharsets.UTF_8).contains(running)) {
            if (System.nanoTime() > deadline) {
                throw new IOException("node " + nodeId + " not running after " + timeoutSeconds + " s (" + log + ")");
            }
            Thread.sleep(50);
        }
    }

    synchronized Process process(long nodeId) {
        return processes.get(nodeId);
    }

    /** SIGKILL: no shutdown hook, no chance to flush or say goodbye. */
    void kill(long nodeId) throws InterruptedException {
        final Process process;
        synchronized (this) {
            process = processes.remove(nodeId);
        }
        process.destroyForcibly();
        process.waitFor(10, TimeUnit.SECONDS);
    }

    synchronized RaftClient client() throws ConfigException {
        final RaftClient client = RaftClient.newBuilder()
                .setProperties(new RaftProperties())
                .setRaftGroup(ClusterGroup.group(config(1)))
                .setRetryPolicy(RetryPolicies.retryUpToMaximumCountWithFixedSleep(
                        400, TimeDuration.valueOf(50, TimeUnit.MILLISECONDS)))
                .build();
        clients.add(client);
        return client;
    }

    /** Every node log, concatenated in launch order. */
    String logs() throws IOException {
        final StringBuilder out = new StringBuilder();
        try (Stream<Path> files = Files.list(dir)) {
            for (final Path file : files.filter(f -> f.toString().endsWith(".log")).sorted().toList()) {
                out.append("==== ").append(file.getFileName()).append('\n');
                out.append(Files.readString(file, StandardCharsets.UTF_8));
            }
        }
        return out.toString();
    }

    void dumpLogs(PrintStream out) {
        try {
            out.println(logs());
        } catch (IOException e) {
            out.println("could not read node logs: " + e);
        }
    }

    synchronized boolean isRunning(long nodeId) {
        final Process process = processes.get(nodeId);
        return process != null && process.isAlive();
    }

    @Override
    public synchronized void close() throws IOException {
        for (final RaftClient client : clients) {
            client.close();
        }
        for (final Process process : processes.values()) {
            process.destroyForcibly();
        }
        for (final Process process : processes.values()) {
            try {
                process.waitFor(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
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
