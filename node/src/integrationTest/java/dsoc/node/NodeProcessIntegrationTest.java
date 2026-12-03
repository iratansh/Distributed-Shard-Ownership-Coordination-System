package dsoc.node;

import static dsoc.consensus.CounterStateMachine.GET;
import static dsoc.consensus.CounterStateMachine.INCREMENT;
import static dsoc.consensus.CounterStateMachine.command;
import static dsoc.consensus.CounterStateMachine.parseValue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Real {@code dsoc-node} processes on loopback (ROADMAP M3 exit criterion). */
@Timeout(120)
class NodeProcessIntegrationTest {

    @TempDir
    Path dir;

    private static RaftClientReply increment(RaftClient client) throws IOException {
        final RaftClientReply reply = client.io().send(command(INCREMENT));
        assertTrue(reply.isSuccess(), reply::toString);
        return reply;
    }

    /** Polls one node until it has applied {@code minIndex}, then returns its value. */
    private static long valueAt(RaftClient client, RaftPeerId node, long minIndex) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            try {
                final RaftClientReply reply = client.io().sendStaleRead(command(GET), minIndex, node);
                if (reply.isSuccess()) {
                    return parseValue(reply.getMessage());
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
                for (long expected = 1; expected <= 3; expected++) {
                    assertEquals(expected, parseValue(increment(client).getMessage()));
                }
                final RaftPeerId oldLeader = client.getLeaderId();
                final long oldLeaderNode = Long.parseLong(oldLeader.toString());

                nodes.kill(oldLeaderNode);
                final RaftClientReply afterKill = increment(client); // Retries until a new leader commits it.
                assertEquals(4, parseValue(afterKill.getMessage()));
                assertNotEquals(oldLeader, client.getLeaderId());

                nodes.start(oldLeaderNode, false);
                assertEquals(4, valueAt(client, oldLeader, afterKill.getLogIndex()));
                assertEquals(5, parseValue(increment(client).getMessage()));
                assertTrue(nodes.logs().contains("recovering Raft storage"));
            } catch (Throwable t) {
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
