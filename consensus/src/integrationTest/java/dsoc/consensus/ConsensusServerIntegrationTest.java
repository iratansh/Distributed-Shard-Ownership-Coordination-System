package dsoc.consensus;

import static dsoc.consensus.LocalCluster.eventually;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import dsoc.core.logging.Logger;
import dsoc.protocol.statemachine.v1.CommandResult;
import dsoc.protocol.statemachine.v1.RegisterValue;
import dsoc.protocol.statemachine.v1.Rejection;
import dsoc.protocol.statemachine.v1.StateDigest;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.util.SizeInBytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Elections, replication, recovery and snapshots with three real Ratis servers over loopback gRPC. */
@Timeout(90)
class ConsensusServerIntegrationTest {

    @TempDir
    Path dataRoot;

    /** Writes key=value and returns the register's new revision (the entry's log index). */
    private static long write(RaftClient client, String key, String value) throws IOException {
        final RaftClientReply reply = client.io().send(CoordinationMessages.write(key, value));
        assertTrue(reply.isSuccess(), reply::toString);
        final CommandResult result = CoordinationMessages.commandResult(reply.getMessage());
        assertTrue(result.hasRegisterWritten(), result::toString);
        assertEquals(reply.getLogIndex(), result.getRegisterWritten().getRevision());
        return result.getRegisterWritten().getRevision();
    }

    private static RegisterValue read(RaftClient client, String key) throws IOException {
        final RaftClientReply reply = client.io().sendReadOnly(CoordinationMessages.read(key));
        assertTrue(reply.isSuccess(), reply::toString);
        return CoordinationMessages.queryResult(reply.getMessage()).getRegisterValue();
    }

    /** Writes keys k0..k(count-1) (cycling through {@code keySpace} keys); returns the last revision. */
    private static long writeMany(RaftClient client, int count, int keySpace) throws IOException {
        long last = 0;
        for (int i = 0; i < count; i++) {
            last = write(client, "k" + (i % keySpace), "v" + i);
        }
        return last;
    }

    @Test
    void formsAGroupAndReplicatesIdenticalStateToEveryMember() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            cluster.awaitLeader();
            final RaftClient client = cluster.client();

            long previous = 0;
            for (int i = 0; i < 5; i++) {
                final long revision = write(client, "k" + i, "v" + i);
                assertTrue(revision > previous, "revisions strictly increase");
                previous = revision;
            }

            cluster.awaitConverged(previous);
            assertEquals("v3", read(client, "k3").getValue().toStringUtf8());
            assertFalse(read(client, "missing").getFound());
            assertEquals(5, cluster.digest(1).getRegisterCount());
            assertTrue(Files.isDirectory(ConsensusServer.groupStorageDir(cluster.config(1))));
        }
    }

    @Test
    void compareAndSetIsLinearizedThroughTheLog() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            cluster.awaitLeader();
            final RaftClient client = cluster.client();

            final CommandResult created = CoordinationMessages.commandResult(client.io()
                    .send(CoordinationMessages.compareAndSet("lock", 0, ByteString.copyFromUtf8("a")))
                    .getMessage());
            final long revision = created.getRegisterWritten().getRevision();
            final CommandResult lost = CoordinationMessages.commandResult(client.io()
                    .send(CoordinationMessages.compareAndSet("lock", 0, ByteString.copyFromUtf8("b")))
                    .getMessage());

            assertEquals(Rejection.Code.REVISION_MISMATCH, lost.getRejection().getCode());
            assertEquals(revision, lost.getRejection().getCurrentRevision());
            assertEquals("a", read(client, "lock").getValue().toStringUtf8());
        }
    }

    @Test
    void leaderShutdownElectsANewLeaderAndKeepsCommittedWrites() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            cluster.awaitLeader();
            final RaftClient client = cluster.client();
            writeMany(client, 3, 3);

            final long oldLeader = cluster.awaitLeader();
            cluster.stop(oldLeader);

            write(client, "after", "failover"); // Succeeds once a new leader is elected.
            final long newLeader = cluster.awaitLeader();
            assertNotEquals(oldLeader, newLeader);
            final long last = write(client, "after", "again");
            cluster.awaitConverged(last);
            assertEquals("v2", read(client, "k2").getValue().toStringUtf8());
        }
    }

    @Test
    void restartedFollowerCatchesUpFromItsLogAndTheLeader() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            final long leader = cluster.awaitLeader();
            final long follower = cluster.nodeIds().stream().filter(id -> id != leader).findFirst().orElseThrow();
            final RaftClient client = cluster.client();
            cluster.awaitConverged(writeMany(client, 2, 2));

            cluster.stop(follower);
            writeMany(client, 3, 5); // A majority (two of three) is still available.

            cluster.start(follower, false);
            cluster.awaitConverged(write(client, "final", "x"));
        }
    }

    @Test
    void wholeClusterRestartRecoversCommittedState() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            cluster.awaitLeader();
            final long last = writeMany(cluster.client(), 4, 4);
            cluster.awaitConverged(last);
            final StateDigest before = cluster.digest(1);

            for (final long id : cluster.nodeIds()) {
                cluster.stop(id);
            }
            cluster.startAll(false);
            cluster.awaitLeader();

            cluster.awaitConverged(last);
            assertEquals(before, cluster.digest(1));
            assertEquals("v3", read(cluster.client(), "k3").getValue().toStringUtf8());
        }
    }

    @Test
    void nodesSnapshotAndRestartFromSnapshotPlusTheRestOfTheLog() throws Exception {
        final ConsensusOptions options = LocalCluster.FAST.withSnapshotThreshold(10);
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3, options)) {
            cluster.startAll(true);
            cluster.awaitLeader();
            final long last = writeMany(cluster.client(), 57, 7); // Not a multiple of the threshold.
            cluster.awaitConverged(last);
            for (final long id : cluster.nodeIds()) {
                eventually("node " + id + " has snapshots", () -> !cluster.snapshotFiles(id).isEmpty());
                final List<String> files = cluster.snapshotFiles(id);
                assertTrue(files.size() <= RatisProperties.SNAPSHOTS_RETAINED + 1, "old snapshots cleaned up: " + files);
            }
            final StateDigest before = cluster.digest(1);

            for (final long id : cluster.nodeIds()) {
                cluster.stop(id);
            }
            cluster.startAll(false);
            cluster.awaitLeader();

            cluster.awaitConverged(last);
            assertEquals(before, cluster.digest(2));
            final long next = write(cluster.client(), "k0", "after-restart");
            assertTrue(next > last);
            cluster.awaitConverged(next);
        }
    }

    @Test
    void laggingFollowerInstallsASnapshotWhenTheLeaderHasPurgedItsLog() throws Exception {
        // Small log segments and purging up to the snapshot index, so the leader's log no longer
        // holds the entries the stopped follower is missing.
        final ConsensusOptions options = LocalCluster.FAST
                .withSnapshotThreshold(10)
                .withOverrides(p -> {
                    RaftServerConfigKeys.Log.setSegmentSizeMax(p, SizeInBytes.valueOf("2KB"));
                    RaftServerConfigKeys.Log.setPreallocatedSize(p, SizeInBytes.valueOf("2KB"));
                    RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(p, true);
                    RaftServerConfigKeys.Log.setPurgeGap(p, 1);
                });
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3, options)) {
            cluster.startAll(true);
            final long leader = cluster.awaitLeader();
            final long follower = cluster.nodeIds().stream().filter(id -> id != leader).findFirst().orElseThrow();
            final RaftClient client = cluster.client();
            final long beforeStop = writeMany(client, 3, 3);
            cluster.awaitConverged(beforeStop);

            cluster.stop(follower);
            final long last = writeMany(client, 300, 20);
            eventually("leader purges the entries the follower needs",
                    () -> cluster.server(leader).logStartIndex() > beforeStop + 1);

            cluster.start(follower, false);
            cluster.awaitConverged(last);
            assertTrue(cluster.stateMachine(follower).snapshotsInstalled() >= 1, "follower installed a snapshot");
            assertEquals(cluster.digest(leader), cluster.digest(follower));
        }
    }

    @Test
    void rejectedCommandsAreResultsAndDoNotStopTheGroup() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            cluster.awaitLeader();
            final RaftClient client = cluster.client();

            final RaftClientReply malformed = client.io().send(CoordinationMessages.raw(new byte[] {(byte) 0xff, 7}));
            assertTrue(malformed.isSuccess(), malformed::toString);
            assertEquals(Rejection.Code.MALFORMED,
                    CoordinationMessages.commandResult(malformed.getMessage()).getRejection().getCode());
            final RaftClientReply empty = client.io().send(CoordinationMessages.write("", "x"));
            assertEquals(Rejection.Code.INVALID_ARGUMENT,
                    CoordinationMessages.commandResult(empty.getMessage()).getRejection().getCode());

            cluster.awaitConverged(write(client, "k", "ok"));
            assertEquals(1, cluster.digest(1).getRegisterCount());
        }
    }

    @Test
    void refusesToStartWithoutStorageUnlessFormatting() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            final IllegalStateException missing = assertThrows(
                    IllegalStateException.class,
                    () -> ConsensusServer.start(
                            cluster.config(1), LocalCluster.FAST,
                            new CoordinationStateMachine(Logger.disabled()), false, Logger.disabled()));
            assertTrue(missing.getMessage().contains("no Raft storage"), missing.getMessage());

            cluster.start(1, true);
            cluster.stop(1);

            final IllegalStateException existing = assertThrows(
                    IllegalStateException.class,
                    () -> ConsensusServer.start(
                            cluster.config(1), LocalCluster.FAST,
                            new CoordinationStateMachine(Logger.disabled()), true, Logger.disabled()));
            assertTrue(existing.getMessage().contains("refusing to format"), existing.getMessage());
            assertEquals(List.of(), cluster.running());
        }
    }

    /**
     * Ratis closes a member, but not the server or the process, when applying an entry throws. The
     * watchdog must report that; a requested close must not be reported.
     */
    @Test
    void reportsAMemberThatStopsWithoutAShutdownRequest() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            final long victim = 2;
            for (final long id : cluster.nodeIds()) {
                cluster.start(id, true, new PoisonableStateMachine(id == victim));
            }
            final RaftClient client = cluster.client();
            assertTrue(client.io().send(Message.valueOf("hello")).isSuccess());
            assertTrue(client.io().send(Message.valueOf(PoisonableStateMachine.POISON)).isSuccess());

            final String reason = cluster.server(victim).stoppedUnexpectedly().get(20, TimeUnit.SECONDS);
            assertTrue(reason.startsWith("Raft member is"), reason);
            assertFalse(cluster.server(victim).info().isAlive());
            assertTrue(client.io().send(Message.valueOf("after")).isSuccess()); // Two nodes are a majority.

            final ConsensusServer survivor = cluster.server(1);
            cluster.stop(victim);
            cluster.stop(3);
            cluster.stop(1);
            Thread.sleep(3 * ConsensusServer.WATCHDOG_PERIOD_MS);
            assertFalse(survivor.stoppedUnexpectedly().isDone(), "a requested close is not a failure");
        }
    }

    /** Applies every entry as a no-op, except that one replica throws on {@link #POISON}. */
    private static final class PoisonableStateMachine extends BaseStateMachine {

        static final String POISON = "poison";

        private final boolean failOnPoison;

        PoisonableStateMachine(boolean failOnPoison) {
            this.failOnPoison = failOnPoison;
        }

        @Override
        public CompletableFuture<Message> applyTransaction(TransactionContext trx) {
            final LogEntryProto entry = trx.getLogEntry();
            if (failOnPoison && entry.getStateMachineLogEntry().getLogData().toStringUtf8().equals(POISON)) {
                throw new IllegalStateException("poisoned entry " + entry.getIndex());
            }
            updateLastAppliedTermIndex(entry.getTerm(), entry.getIndex());
            return CompletableFuture.completedFuture(Message.EMPTY);
        }
    }

    /** Membership and failure suspicion from Ratis (ROADMAP M8): contact times grow for a stopped peer. */
    @Test
    void theLeaderReportsHowRecentlyEachFollowerWasHeardFrom() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            final RaftClient client = cluster.client();
            write(client, "k", "v");
            final long leader = cluster.awaitLeader();
            eventually("the leader hears from both followers", () -> {
                final ConsensusServer.Status status = cluster.server(leader).status();
                return status.role().equals("LEADER") && status.contacts().size() == 2
                        && status.contacts().stream().allMatch(c -> c.lastContactMs() < 1_000);
            });
            final long follower = leader % 3 + 1;
            final ConsensusServer.Status followerView = cluster.server(follower).status();
            assertEquals("FOLLOWER", followerView.role());
            assertEquals(leader, followerView.leaderId());
            assertEquals(List.of(leader), followerView.contacts().stream().map(ConsensusServer.PeerContact::nodeId).toList());

            cluster.stop(follower);
            eventually("the stopped follower's contact time grows", () -> cluster.server(leader).status().contacts().stream()
                    .anyMatch(c -> c.nodeId() == follower && c.lastContactMs() > 2_000));
            final long other = cluster.running().stream().filter(id -> id != leader).findFirst().orElseThrow();
            assertTrue(cluster.server(leader).status().contacts().stream()
                    .anyMatch(c -> c.nodeId() == other && c.lastContactMs() < 1_000), "the live follower is still heard from");
        }
    }
}
