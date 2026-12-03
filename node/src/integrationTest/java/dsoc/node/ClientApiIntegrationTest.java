package dsoc.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import dsoc.client.CompareAndSetResult;
import dsoc.client.DsocClient;
import dsoc.client.DsocException;
import dsoc.client.Versioned;
import dsoc.core.config.NodeConfig;
import dsoc.protocol.client.v1.CloseSessionRequest;
import dsoc.protocol.client.v1.Error;
import dsoc.protocol.client.v1.OpenSessionRequest;
import dsoc.protocol.client.v1.ReadRequest;
import dsoc.protocol.client.v1.Request;
import dsoc.protocol.client.v1.Response;
import dsoc.protocol.client.v1.WriteRequest;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** The client protocol against real {@code dsoc-node} processes (ROADMAP M6). */
@Timeout(180)
class ClientApiIntegrationTest {

    private static final DsocClient.Options FAST = new DsocClient.Options(
            Duration.ofMillis(500), Duration.ofSeconds(6), Duration.ofSeconds(30), Duration.ofSeconds(30));

    @TempDir
    Path dir;

    @Test
    void servesRegistersAndRedirectsToTheLeader() throws Throwable {
        try (NodeProcesses nodes = started(3, 10_000);
                DsocClient client = client(nodes, FAST)) {
            try {
                final long revision = client.write("k", "v1");
                final long leader = client.connectedNode(); // Commands succeed only at the leader.

                final Versioned read = client.read("k");
                assertEquals("v1", read.valueUtf8());
                assertEquals(revision, read.revision());
                assertFalse(client.read("missing").found());

                final CompareAndSetResult stale = client.compareAndSet("k", revision - 1, ByteString.copyFromUtf8("x"));
                assertFalse(stale.succeeded());
                assertEquals(revision, stale.revision());
                final CompareAndSetResult fresh = client.compareAndSet("k", revision, ByteString.copyFromUtf8("v2"));
                assertTrue(fresh.succeeded());
                assertTrue(fresh.revision() > revision);

                final DsocException invalid = assertThrows(DsocException.class, () -> client.write("", "x"));
                assertEquals(Error.Code.INVALID_ARGUMENT, invalid.code());
                assertFalse(invalid.mayHaveBeenApplied());

                final long follower = leader % 3 + 1;
                try (RawClient raw = raw(nodes, follower)) {
                    final Response notLeader = raw.send(openSession(30_000));
                    assertEquals(Error.Code.NOT_LEADER, notLeader.getError().getCode());
                    assertEquals(leader, notLeader.getError().getLeaderHint());
                    // Followers serve linearizable reads (Ratis asks the leader for a read index).
                    final Response read2 = raw.send(Request.newBuilder().setRead(ReadRequest.newBuilder().setKey("k")));
                    assertEquals("v2", read2.getRead().getValue().toStringUtf8());
                }
            } catch (Throwable t) {
                nodes.dumpLogs(System.err);
                throw t;
            }
        }
    }

    /**
     * ROADMAP M6 exit criterion: an identical retry of a command, sent to a different leader after
     * the first one died, after the register was overwritten, and after a snapshot and a restart
     * of the whole cluster, returns the first result and never applies again.
     */
    @Test
    void aRetriedCommandIsAppliedOnceAcrossLeaderChangesSnapshotsAndRestarts() throws Throwable {
        try (NodeProcesses nodes = started(3, 5)) {
            try {
                final long leader = awaitLeader(nodes, List.of(1L, 2L, 3L));
                final Request.Builder original;
                final long firstRevision;
                try (RawClient raw = raw(nodes, leader)) {
                    final long session = raw.send(openSession(60_000)).getSessionOpened().getSessionId();
                    original = Request.newBuilder()
                            .setSessionId(session)
                            .setSequence(1)
                            .setWrite(WriteRequest.newBuilder().setKey("k").setValue(ByteString.copyFromUtf8("first")));
                    firstRevision = raw.send(original.clone()).getWrite().getRevision();
                }

                // 1. The leader dies; the retry reaches the new leader.
                nodes.kill(leader);
                final List<Long> survivors = List.of(1L, 2L, 3L).stream().filter(id -> id != leader).toList();
                final long newLeader = awaitLeader(nodes, survivors);
                assertNotEquals(leader, newLeader);
                assertEquals(firstRevision, retry(nodes, newLeader, original).getWrite().getRevision());

                // 2. Someone else overwrites the register, and enough entries pass to take snapshots.
                final long otherRevision;
                try (DsocClient client = client(nodes, FAST)) {
                    otherRevision = client.write("k", "other");
                    for (int i = 0; i < 20; i++) {
                        client.write("filler" + i, "x");
                    }
                }
                assertEquals(firstRevision, retry(nodes, newLeader, original).getWrite().getRevision());

                // 3. Restart every node: sessions come back from snapshots and the log.
                nodes.start(leader, false);
                nodes.awaitRunning(leader, 60);
                for (long id = 1; id <= 3; id++) {
                    nodes.kill(id);
                }
                for (long id = 1; id <= 3; id++) {
                    nodes.start(id, false);
                }
                for (long id = 1; id <= 3; id++) {
                    nodes.awaitRunning(id, 60);
                }
                final long restartedLeader = awaitLeader(nodes, List.of(1L, 2L, 3L));
                assertEquals(firstRevision, retry(nodes, restartedLeader, original).getWrite().getRevision());
                try (RawClient raw = raw(nodes, restartedLeader)) {
                    final Response read = raw.send(Request.newBuilder().setRead(ReadRequest.newBuilder().setKey("k")));
                    assertEquals("other", read.getRead().getValue().toStringUtf8(), "the retries never wrote again");
                    assertEquals(otherRevision, read.getRead().getRevision());

                    final Response next = raw.send(original.clone().setSequence(2)
                            .setWrite(WriteRequest.newBuilder().setKey("k").setValue(ByteString.copyFromUtf8("second"))));
                    assertTrue(next.getWrite().getRevision() > otherRevision);
                    assertEquals(Error.Code.STALE_SEQUENCE, raw.send(original.clone()).getError().getCode());
                }
                assertTrue(nodes.logs().contains("loaded snapshot at index"), "a restart loaded a snapshot");
            } catch (Throwable t) {
                nodes.dumpLogs(System.err);
                throw t;
            }
        }
    }

    @Test
    void idleSessionsExpireUnlessKeptAlive() throws Throwable {
        final DsocClient.Options shortSessions = new DsocClient.Options(
                Duration.ofMillis(500), Duration.ofSeconds(6), Duration.ofSeconds(30), Duration.ofSeconds(1));
        try (NodeProcesses nodes = started(3, 10_000);
                DsocClient kept = client(nodes, shortSessions);
                DsocClient busy = client(nodes, FAST)) {
            try {
                kept.write("kept", "1");
                final long keptSession = kept.sessionId();
                final long leader = awaitLeader(nodes, List.of(1L, 2L, 3L));
                final long idleSession;
                try (RawClient raw = raw(nodes, leader)) {
                    idleSession = raw.send(openSession(1_000)).getSessionOpened().getSessionId();
                }

                // Cluster time advances only with commands, so keep writing for a while.
                final long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (System.nanoTime() < end) {
                    busy.write("tick", "t");
                    Thread.sleep(50);
                }

                try (RawClient raw = raw(nodes, leader)) {
                    final Response expired = raw.send(Request.newBuilder().setSessionId(idleSession).setSequence(1)
                            .setWrite(WriteRequest.newBuilder().setKey("k").setValue(ByteString.copyFromUtf8("late"))));
                    assertEquals(Error.Code.UNKNOWN_SESSION, expired.getError().getCode());
                }
                kept.write("kept", "2");
                assertEquals(keptSession, kept.sessionId(), "keep-alives kept the session open");
                assertFalse(busy.read("k").found(), "the expired session's write was not applied");
            } catch (Throwable t) {
                nodes.dumpLogs(System.err);
                throw t;
            }
        }
    }

    @Test
    void handshakeChecksTheClusterAndTheProtocolVersion() throws Throwable {
        try (NodeProcesses nodes = started(1, 10_000)) {
            final NodeConfig config = nodes.config(1);
            try (RawClient wrongCluster = new RawClient(address(config), "some-other-cluster")) {
                assertEquals(Error.Code.WRONG_CLUSTER, wrongCluster.welcome().getError().getCode());
            }
            try (RawClient wrongVersion = new RawClient(address(config), config.clusterId(), 2)) {
                assertEquals(Error.Code.UNSUPPORTED_VERSION, wrongVersion.welcome().getError().getCode());
            }
            try (RawClient ok = new RawClient(address(config), config.clusterId())) {
                assertEquals(1, ok.welcome().getWelcome().getNodeId());
            }
        }
    }

    // ------------------------------------------------------------------------------ helpers

    private NodeProcesses started(int size, long snapshotThreshold) throws IOException, InterruptedException {
        final NodeProcesses nodes = new NodeProcesses(dir, size, snapshotThreshold);
        nodes.startAll(true);
        for (long id = 1; id <= size; id++) {
            nodes.awaitRunning(id, 60);
        }
        return nodes;
    }

    private static InetSocketAddress address(NodeConfig config) {
        return new InetSocketAddress(config.clientListen().host(), config.clientListen().port());
    }

    /** A client for a three-node cluster. */
    private static DsocClient client(NodeProcesses nodes, DsocClient.Options options) throws Exception {
        final Map<Long, InetSocketAddress> addresses = new TreeMap<>();
        for (long id = 1; id <= 3; id++) {
            addresses.put(id, address(nodes.config(id)));
        }
        return new DsocClient(nodes.config(1).clusterId(), addresses, options);
    }

    private static RawClient raw(NodeProcesses nodes, long id) throws Exception {
        final NodeConfig config = nodes.config(id);
        return new RawClient(address(config), config.clusterId());
    }

    private static Request.Builder openSession(long timeoutMs) {
        return Request.newBuilder().setOpenSession(OpenSessionRequest.newBuilder().setTimeoutMs(timeoutMs));
    }

    /** Sends an identical copy of {@code request} to node {@code id}, retrying while it is unavailable. */
    private static Response retry(NodeProcesses nodes, long id, Request.Builder request) throws Exception {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            try (RawClient raw = raw(nodes, id)) {
                final Response response = raw.send(request.clone());
                if (!response.hasError() || response.getError().getCode() != Error.Code.UNAVAILABLE) {
                    return response;
                }
            } catch (IOException notYet) {
                // Not listening yet.
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("node " + id + " did not answer");
            }
            Thread.sleep(200);
        }
    }

    /** Waits until one of {@code candidates} accepts a command, and returns it. */
    private static long awaitLeader(NodeProcesses nodes, List<Long> candidates) throws Exception {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            for (final long id : candidates) {
                try (RawClient raw = raw(nodes, id)) {
                    final Response opened = raw.send(openSession(5_000));
                    if (opened.hasSessionOpened()) {
                        raw.send(Request.newBuilder()
                                .setSessionId(opened.getSessionOpened().getSessionId())
                                .setSequence(1)
                                .setCloseSession(CloseSessionRequest.getDefaultInstance()));
                        return id;
                    }
                } catch (IOException notYet) {
                    // Not listening yet.
                }
            }
            Thread.sleep(200);
        }
        throw new AssertionError("no leader among " + candidates);
    }
}
