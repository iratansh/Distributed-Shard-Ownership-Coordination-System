package dsoc.chaos;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import dsoc.chaos.cluster.DockerCluster;
import dsoc.chaos.history.History;
import dsoc.chaos.history.Op;
import dsoc.chaos.linearizability.LinearizabilityChecker;
import dsoc.chaos.nemesis.Nemesis;
import dsoc.chaos.workload.RegisterWorkload;
import dsoc.client.DsocClient;
import dsoc.consensus.CoordinationMessages;
import dsoc.protocol.statemachine.v1.StateDigest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.RaftClientReply;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Randomized fault injection against three real {@code dsoc-node} processes in Docker (ROADMAP M5
 * and M6 exit criteria): crashes, pauses, partitions and a degraded network during a concurrent
 * register workload through the client API. The recorded history must be linearizable (which
 * includes: no retried command applied twice), and all replicas must converge.
 *
 * <p>Needs Docker; skipped if it is not available. Run longer with {@code -Pchaos.seconds=N}, and
 * replay a fault schedule with {@code -Pchaos.seed=S} (timing still varies between runs). Each run
 * leaves its configurations, node logs and history under {@code chaos/build/chaos/run-<seed>}.
 */
@Timeout(value = 30, unit = TimeUnit.MINUTES)
class ChaosIntegrationTest {

    private static final int CLIENTS = 5;
    private static final int KEYS = 3;
    private static final long SNAPSHOT_THRESHOLD = 100;

    @Test
    void randomFaultsProduceOnlyLinearizableHistoriesAndReplicasConverge() throws Exception {
        run(3, false, "run-", 20);
    }

    /**
     * ROADMAP M9: a five-node cluster under an aggressive schedule that also loses a majority and
     * overlaps faults. The cluster is unavailable while a majority is down, so the progress bar is
     * lower; safety (linearizability, convergence) must hold all the same.
     */
    @Test
    void fiveNodesSurviveOverlappingFaultsAndMajorityLoss() throws Exception {
        run(5, true, "five-", 5);
    }

    private void run(int nodes, boolean aggressive, String prefix, long minOpsPerSecond) throws Exception {
        assumeTrue(DockerCluster.dockerAvailable(), "Docker is not available; skipping the chaos test");
        final long seed = Long.getLong("dsoc.chaos.seed", System.nanoTime());
        final long seconds = Long.getLong("dsoc.chaos.seconds", 30);
        final Path workDir = Path.of(System.getProperty("dsoc.chaos.workDir")).resolve(prefix + seed);
        final Path sourceDir = Path.of(System.getProperty("dsoc.sourceDir"));
        final Path nodeInstall = Path.of(System.getProperty("dsoc.node.install"));
        System.err.printf("chaos: seed=%d duration=%ds workDir=%s%n", seed, seconds, workDir);

        try (DockerCluster cluster = new DockerCluster(sourceDir, nodeInstall, workDir, nodes, SNAPSHOT_THRESHOLD)) {
            try {
                for (final long id : cluster.nodeIds()) {
                    cluster.start(id, true);
                }
                final RaftClient client = cluster.client();
                cluster.awaitLeader(60);
                final RegisterWorkload workload =
                        new RegisterWorkload(CLIENTS, KEYS, () -> cluster.dsocClient(DsocClient.Options.DEFAULTS));
                final Nemesis nemesis = new Nemesis(cluster, seed, aggressive);

                workload.start(seed);
                try {
                    nemesis.run(TimeUnit.SECONDS.toMillis(seconds));
                } finally {
                    cluster.heal();
                    for (final long id : cluster.nodeIds()) {
                        if (!cluster.isRunning(id)) {
                            cluster.start(id, false);
                        }
                    }
                }
                Thread.sleep(5_000); // The workload keeps running against the healed cluster.
                workload.stop();
                workload.finalReads();

                final History history = workload.history();
                history.writeTo(workDir.resolve("history.txt"));
                final List<Op> ops = history.ops();
                final long start = System.nanoTime();
                final LinearizabilityChecker.Result result = LinearizabilityChecker.check(ops, TimeUnit.MINUTES.toMillis(5));
                final long checkMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

                report(seed, nemesis, ops, result, checkMillis, workDir);
                assertEquals(LinearizabilityChecker.Verdict.LINEARIZABLE, result.verdict(), result::explanation);

                assertReplicasConverge(cluster, client);
                final long completed = ops.stream().filter(op -> op.outcome() != Op.Outcome.UNKNOWN).count();
                assertTrue(completed > minOpsPerSecond * seconds, "made progress: " + completed + " completed operations");
                assertTrue(nemesis.events().size() >= seconds / 10, "injected faults: " + nemesis.events().size());
                for (final long id : cluster.nodeIds()) {
                    assertTrue(cluster.isRunning(id), "node " + id + " is still running");
                }
            } catch (Throwable t) {
                System.err.println("chaos test failed with seed " + seed + "; node logs and history are in " + workDir);
                throw t;
            }
        }
    }

    /**
     * Negative control: the harness must catch a real anomaly. A read served by an isolated node
     * without Ratis's linearizable read path returns a value the majority has already overwritten,
     * and the checker must reject the history.
     */
    @Test
    void detectsStaleReadsFromAnIsolatedNode() throws Exception {
        assumeTrue(DockerCluster.dockerAvailable(), "Docker is not available; skipping the chaos test");
        final Path workDir = Path.of(System.getProperty("dsoc.chaos.workDir")).resolve("stale-read-" + System.nanoTime());
        try (DockerCluster cluster = new DockerCluster(
                Path.of(System.getProperty("dsoc.sourceDir")), Path.of(System.getProperty("dsoc.node.install")),
                workDir, 3, SNAPSHOT_THRESHOLD)) {
            for (final long id : cluster.nodeIds()) {
                cluster.start(id, true);
            }
            final RaftClient client = cluster.client();
            final long leader = cluster.awaitLeader(60);
            final History history = new History();

            final History.Pending first = history.invoke(0, Op.Kind.WRITE, "k", "old", 0);
            final RaftClientReply written = client.io().send(CoordinationMessages.write("k", "old"));
            first.ok(CoordinationMessages.commandResult(written.getMessage()).getRegisterWritten().getRevision());
            final long isolated = leader % 3 + 1; // A follower.
            digestAt(client, isolated, written.getLogIndex());

            cluster.partition(Set.of(isolated));
            final History.Pending second = history.invoke(0, Op.Kind.WRITE, "k", "new", 0);
            final RaftClientReply overwritten = client.io().send(CoordinationMessages.write("k", "new"));
            second.ok(CoordinationMessages.commandResult(overwritten.getMessage()).getRegisterWritten().getRevision());

            final History.Pending staleRead = history.invoke(1, Op.Kind.READ, "k", null, 0);
            final RaftClientReply stale = client.io().sendStaleRead(
                    CoordinationMessages.read("k"), 0, DockerCluster.peerId(isolated));
            final var value = CoordinationMessages.queryResult(stale.getMessage()).getRegisterValue();
            staleRead.read(value.getValue().toStringUtf8(), value.getRevision());
            assertEquals("old", value.getValue().toStringUtf8(), "the isolated node has not seen the new write");

            final LinearizabilityChecker.Result result = LinearizabilityChecker.check(history.ops(), 10_000);
            assertEquals(LinearizabilityChecker.Verdict.NOT_LINEARIZABLE, result.verdict());
            System.err.println("chaos: negative control rejected as expected:\n" + result.explanation());
        }
    }

    /** After the faults, every replica reaches the same state at the latest index. */
    private static void assertReplicasConverge(DockerCluster cluster, RaftClient client) throws Exception {
        final RaftClientReply marker = client.io().send(CoordinationMessages.write("converged", "yes"));
        assertTrue(marker.isSuccess(), marker::toString);
        final long last = marker.getLogIndex();
        StateDigest expected = null;
        for (final long id : cluster.nodeIds()) {
            final StateDigest digest = digestAt(client, id, last);
            assertTrue(digest.getLastCommandIndex() >= last, "node " + id + " applied " + last);
            if (expected == null) {
                expected = digest;
            }
            assertEquals(expected, digest, "node " + id + " diverged");
        }
    }

    /** Polls node {@code id} until it has applied {@code minIndex}, then returns its digest. */
    private static StateDigest digestAt(RaftClient client, long id, long minIndex) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (true) {
            try {
                final RaftClientReply reply = client.io().sendStaleRead(CoordinationMessages.digest(), minIndex, DockerCluster.peerId(id));
                if (reply.isSuccess()) {
                    final StateDigest digest = CoordinationMessages.queryResult(reply.getMessage()).getStateDigest();
                    // Later writes may land between nodes; compare at a common index.
                    if (digest.getLastCommandIndex() == minIndex) {
                        return digest;
                    }
                    throw new AssertionError("node " + id + " is past index " + minIndex + "; writes are still arriving");
                }
            } catch (IOException notYet) {
                // Not caught up yet.
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("node " + id + " did not apply index " + minIndex + " within 60 s; it is at "
                        + appliedIndex(client, id) + " (a follower that stopped catching up)");
            }
            Thread.sleep(200);
        }
    }

    /** The node's last applied command index, or a description of why it could not be read. */
    private static String appliedIndex(RaftClient client, long id) {
        try {
            final RaftClientReply reply = client.io().sendStaleRead(CoordinationMessages.digest(), 0, DockerCluster.peerId(id));
            return reply.isSuccess()
                    ? Long.toString(CoordinationMessages.queryResult(reply.getMessage()).getStateDigest().getLastCommandIndex())
                    : "unknown (" + reply.getException() + ")";
        } catch (IOException e) {
            return "unknown (" + e.getMessage() + ")";
        }
    }

    private static void report(
            long seed, Nemesis nemesis, List<Op> ops, LinearizabilityChecker.Result result, long checkMillis, Path workDir)
            throws IOException {
        final Map<Op.Kind, Map<Op.Outcome, Long>> counts = new EnumMap<>(Op.Kind.class);
        for (final Op op : ops) {
            counts.computeIfAbsent(op.kind(), k -> new EnumMap<>(Op.Outcome.class)).merge(op.outcome(), 1L, Long::sum);
        }
        final String faults = nemesis.events().stream().map(e -> "  " + e).collect(Collectors.joining("\n"));
        final String text = "seed " + seed + "\n"
                + "operations " + ops.size() + " " + counts + "\n"
                + "verdict " + result.verdict() + " (checked in " + checkMillis + " ms)\n"
                + (result.isLinearizable() ? "" : result.explanation() + "\n")
                + "faults (" + nemesis.events().size() + "):\n" + faults + "\n";
        Files.writeString(workDir.resolve("report.txt"), text, StandardCharsets.UTF_8);
        System.err.print("chaos: " + text);
    }
}
