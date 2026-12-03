package dsoc.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.consensus.ClusterGroup;
import dsoc.consensus.CoordinationMessages;
import dsoc.protocol.statemachine.v1.CommandResult;
import dsoc.protocol.statemachine.v1.QueryResult;
import dsoc.protocol.statemachine.v1.StateDigest;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Real {@code dsoc-node} processes on loopback (ROADMAP M3 and M4 exit criteria). */
@Timeout(180)
class NodeProcessIntegrationTest {

    @TempDir
    Path dir;

    /** Writes key=value; returns the reply (its log index is the register's revision). */
    private static RaftClientReply write(RaftClient client, String key, String value) throws IOException {
        final RaftClientReply reply = client.io().send(CoordinationMessages.write(key, value));
        assertTrue(reply.isSuccess(), reply::toString);
        final CommandResult result = CoordinationMessages.commandResult(reply.getMessage());
        assertTrue(result.hasRegisterWritten(), result::toString);
        return reply;
    }

    private static String read(RaftClient client, String key) throws IOException {
        final RaftClientReply reply = client.io().sendReadOnly(CoordinationMessages.read(key));
        assertTrue(reply.isSuccess(), reply::toString);
        return CoordinationMessages.queryResult(reply.getMessage()).getRegisterValue().getValue().toStringUtf8();
    }

    /** Polls one node until it has applied {@code minIndex}, then returns its answer to {@code query}. */
    private static QueryResult queryAt(RaftClient client, RaftPeerId node, Message query, long minIndex)
            throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            try {
                final RaftClientReply reply = client.io().sendStaleRead(query, minIndex, node);
                if (reply.isSuccess()) {
                    return CoordinationMessages.queryResult(reply.getMessage());
                }
            } catch (IOException notYet) {
                // Not started, or not caught up to minIndex yet.
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("node " + node + " did not apply index " + minIndex);
            }
            Thread.sleep(100);
        }
    }

    @Test
    void clusterReelectsAfterLeaderKillAndRestartedNodeCatchesUp() throws Throwable {
        try (NodeProcesses nodes = new NodeProcesses(dir, 3)) {
            try {
                nodes.startAll(true);
                final RaftClient client = nodes.client();
                for (int i = 1; i <= 3; i++) {
                    write(client, "k" + i, "v" + i);
                }
                final RaftPeerId oldLeader = client.getLeaderId();
                final long oldLeaderNode = Long.parseLong(oldLeader.toString());

                nodes.kill(oldLeaderNode);
                final RaftClientReply afterKill = write(client, "k4", "v4"); // Retries until a new leader commits it.
                assertNotEquals(oldLeader, client.getLeaderId());

                nodes.start(oldLeaderNode, false);
                final QueryResult caughtUp = queryAt(
                        client, oldLeader, CoordinationMessages.read("k4"), afterKill.getLogIndex());
                assertEquals("v4", caughtUp.getRegisterValue().getValue().toStringUtf8());
                write(client, "k5", "v5");
                assertTrue(nodes.logs().contains("recovering Raft storage"));
            } catch (Throwable t) {
                nodes.dumpLogs(System.err);
                throw t;
            }
        }
    }

    /**
     * Random SIGKILLs and restarts of random nodes (leaders included) during a stream of writes,
     * with snapshots every few entries so some kills land while a snapshot is being written.
     * Afterwards every replica must hold identical state, and every acknowledged write must be
     * readable. One node at a time is down, so a majority is always available.
     */
    @Test
    void randomCrashesNeverLoseAcknowledgedWritesOrDivergeReplicas() throws Throwable {
        final long seed = System.nanoTime();
        final SplittableRandom random = new SplittableRandom(seed);
        try (NodeProcesses nodes = new NodeProcesses(dir, 3, 8)) {
            try {
                nodes.startAll(true);
                for (long id = 1; id <= 3; id++) {
                    nodes.awaitRunning(id, 60);
                }
                final RaftClient client = nodes.client();
                write(client, "warmup", "x");

                final AtomicBoolean stop = new AtomicBoolean();
                final List<Long> killed = new ArrayList<>();
                final CompletableFuture<Void> chaos = CompletableFuture.runAsync(() -> {
                    try {
                        // At least 15 s and 5 kills. A restarted node must be running again before
                        // the next kill, so at most one node is down even where JVMs start slowly.
                        final long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                        while (System.nanoTime() < end || killed.size() < 5) {
                            Thread.sleep(300 + random.nextInt(900));
                            final long victim = 1L + random.nextInt(3);
                            nodes.kill(victim);
                            killed.add(victim);
                            Thread.sleep(200 + random.nextInt(600));
                            nodes.start(victim, false);
                            nodes.awaitRunning(victim, 60);
                        }
                    } catch (IOException | InterruptedException e) {
                        throw new IllegalStateException(e);
                    } finally {
                        stop.set(true);
                    }
                });

                // Sequential writes; each is retried by the client until acknowledged.
                final Map<String, String> acknowledged = new HashMap<>();
                int writes = 0;
                while (!stop.get()) {
                    final String key = "k" + (writes % 16);
                    final String value = "v" + writes;
                    write(client, key, value);
                    acknowledged.put(key, value);
                    writes++;
                }
                chaos.join();

                final long last = write(client, "done", "yes").getLogIndex();
                StateDigest expected = null;
                for (long id = 1; id <= 3; id++) {
                    assertTrue(nodes.isRunning(id), "node " + id + " is running");
                    final StateDigest digest = queryAt(
                            client, ClusterGroup.peerId(id), CoordinationMessages.digest(), last).getStateDigest();
                    assertEquals(last, digest.getLastCommandIndex(), "node " + id);
                    if (expected == null) {
                        expected = digest;
                    }
                    assertEquals(expected, digest, "node " + id + " diverged");
                }
                for (final Map.Entry<String, String> entry : acknowledged.entrySet()) {
                    assertEquals(entry.getValue(), read(client, entry.getKey()), "key " + entry.getKey());
                }
                assertTrue(writes > 50, "made progress during chaos: " + writes + " writes");
                assertTrue(killed.size() >= 5, "killed nodes " + killed.size() + " times");
                assertTrue(nodes.logs().contains("loaded snapshot at index"), "some restart loaded a snapshot");
                final String logs = nodes.logs();
                System.err.printf(
                        "crash test: seed=%d writes=%d kills=%s snapshot-loads=%d interrupted-snapshot-cleanups=%d%n",
                        seed, writes, killed, count(logs, "loaded snapshot at index"),
                        count(logs, "left by an interrupted snapshot"));
            } catch (Throwable t) {
                System.err.println("crash test failed with seed " + seed);
                nodes.dumpLogs(System.err);
                throw t;
            }
        }
    }

    @Test
    void sigtermShutsDownCleanly() throws Throwable {
        try (NodeProcesses nodes = new NodeProcesses(dir, 3)) {
            try {
                final Process process = nodes.start(1, true);
                waitForLog(nodes, "node1: state RUNNING");

                process.destroy(); // SIGTERM
                assertTrue(process.waitFor(20, TimeUnit.SECONDS), "node did not exit after SIGTERM");
                assertEquals(143, process.exitValue()); // 128 + SIGTERM
                assertTrue(nodes.logs().contains("node1: state STOPPED"));
            } catch (Throwable t) {
                nodes.dumpLogs(System.err);
                throw t;
            }
        }
    }

    @Test
    void refusesToStartOnEmptyStorageWithoutFormat() throws Throwable {
        try (NodeProcesses nodes = new NodeProcesses(dir, 3)) {
            try {
                final Process process = nodes.start(2, false);

                assertTrue(process.waitFor(30, TimeUnit.SECONDS), "node did not exit");
                assertEquals(1, process.exitValue());
                assertTrue(nodes.logs().contains("no Raft storage"));
            } catch (Throwable t) {
                nodes.dumpLogs(System.err);
                throw t;
            }
        }
    }

    private static int count(String text, String needle) {
        int count = 0;
        for (int i = text.indexOf(needle); i >= 0; i = text.indexOf(needle, i + needle.length())) {
            count++;
        }
        return count;
    }

    private static void waitForLog(NodeProcesses nodes, String text) throws IOException, InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!nodes.logs().contains(text)) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for log line: " + text);
            }
            Thread.sleep(50);
        }
    }
}
