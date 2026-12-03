package dsoc.consensus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.core.config.ClusterMember;
import dsoc.core.config.NodeConfig;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.RaftClientReply;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Adding and removing members through Ratis's joint consensus (ROADMAP M9). */
@Timeout(120)
class MembershipIntegrationTest {

    /** Snapshots every 50 entries and small log segments, so the leader purges its log quickly. */
    private static final ConsensusOptions PURGING = LocalCluster.FAST
            .withSnapshotThreshold(50)
            .withLogSegmentBytes(64 * 1024);

    @TempDir
    Path dataRoot;

    private static long write(RaftClient client, String key, String value) throws IOException {
        final RaftClientReply reply = client.io().send(CoordinationMessages.write(key, value));
        assertTrue(reply.isSuccess(), reply::toString);
        return reply.getLogIndex();
    }

    /** Writes continuously on a background thread until stopped; counts acknowledged writes. */
    private static Thread writer(RaftClient client, AtomicBoolean stop, AtomicLong written) {
        return Thread.ofPlatform().start(() -> {
            for (int i = 0; !stop.get(); i++) {
                try {
                    write(client, "load" + (i % 32), "v" + i);
                    written.incrementAndGet();
                } catch (IOException | RuntimeException e) {
                    // Keep going: a membership change can make a write wait or fail.
                }
            }
        });
    }

    private static List<Long> ids(List<ClusterMember> members) {
        return members.stream().map(ClusterMember::id).toList();
    }

    /** ROADMAP M9 exit criterion, in-process: a fourth node joins under load and catches up via snapshot. */
    @Test
    void aFourthNodeJoinsUnderLoadAndCatchesUpViaASnapshot() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3, PURGING);
                MembershipAdmin admin = new MembershipAdmin(cluster.config(1))) {
            cluster.startAll(true);
            final RaftClient client = cluster.client();
            for (int i = 0; i < 3_000; i++) {
                write(client, "k" + (i % 64), "v" + i);
            }
            final long leader = cluster.awaitLeader();
            LocalCluster.eventually("the leader purged its log", () -> cluster.server(leader).logStartIndex() > 1_000);

            final AtomicBoolean stop = new AtomicBoolean();
            final AtomicLong written = new AtomicLong();
            final Thread load = writer(client, stop, written);
            final NodeConfig joining = cluster.newMemberConfig();
            cluster.start(joining.nodeId(), true);
            final long before = written.get();
            assertTrue(admin.add(new ClusterMember(joining.nodeId(), joining.peerListen())));
            stop.set(true);
            load.join();

            assertEquals(List.of(1L, 2L, 3L, 4L), ids(admin.members()));
            assertTrue(written.get() > before, "writes continued during the change");
            final long last = write(client, "done", "yes"); // The load has stopped: this is the last command.
            cluster.awaitConverged(last);
            assertTrue(cluster.stateMachine(joining.nodeId()).snapshotsInstalled() >= 1,
                    "the new node caught up by installing a snapshot");
            assertFalse(admin.add(new ClusterMember(joining.nodeId(), joining.peerListen())), "already a member");
        }
    }

    @Test
    void theLeaderCanBeRemovedAndTheRestCarryOn() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3);
                MembershipAdmin admin = new MembershipAdmin(cluster.config(1))) {
            cluster.startAll(true);
            final RaftClient client = cluster.client();
            write(client, "k", "1");
            final NodeConfig joining = cluster.newMemberConfig();
            cluster.start(joining.nodeId(), true);
            admin.add(new ClusterMember(joining.nodeId(), joining.peerListen()));

            final long leader = cluster.awaitLeader();
            assertTrue(admin.remove(leader));
            assertFalse(ids(admin.members()).contains(leader));
            assertEquals(3, admin.members().size());
            cluster.stop(leader);

            final long last = write(client, "k", "2");
            cluster.awaitConverged(last);
            assertFalse(admin.remove(leader), "already removed");
        }
    }

    @Test
    void theNewMembershipSurvivesAFullRestart() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3, PURGING);
                MembershipAdmin admin = new MembershipAdmin(cluster.config(1))) {
            cluster.startAll(true);
            final RaftClient client = cluster.client();
            for (int i = 0; i < 500; i++) {
                write(client, "k" + (i % 16), "v" + i);
            }
            final NodeConfig joining = cluster.newMemberConfig();
            cluster.start(joining.nodeId(), true);
            admin.add(new ClusterMember(joining.nodeId(), joining.peerListen()));
            for (int i = 0; i < 500; i++) { // More snapshots and purging after the change.
                write(client, "k" + (i % 16), "w" + i);
            }

            for (final long id : List.of(1L, 2L, 3L, 4L)) {
                cluster.stop(id);
            }
            // Nodes 1-3 are configured with three members; the persisted configuration wins.
            for (final long id : List.of(1L, 2L, 3L, 4L)) {
                cluster.start(id, false);
            }
            assertEquals(List.of(1L, 2L, 3L, 4L), ids(admin.members()));
            final long last = write(client, "after", "restart");
            cluster.awaitConverged(last);
        }
    }

    /**
     * Log retention (ROADMAP M9): a follower that is down does not pin the leader's log; when it
     * returns, it installs a snapshot.
     */
    @Test
    void theLogStaysBoundedWhileAFollowerIsDown() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3, PURGING)) {
            cluster.startAll(true);
            final RaftClient client = cluster.client();
            write(client, "k", "first");
            final long leader = cluster.awaitLeader();
            final long follower = leader % 3 + 1;
            cluster.stop(follower);

            long last = 0;
            for (int i = 0; i < 3_000; i++) {
                last = write(client, "k" + (i % 64), "v" + i);
            }
            final long finalIndex = last;
            LocalCluster.eventually("the leader purged its log although a follower is down",
                    () -> cluster.server(leader).logStartIndex() > 1_000);

            cluster.start(follower, false);
            cluster.awaitConverged(finalIndex);
            assertTrue(cluster.stateMachine(follower).snapshotsInstalled() >= 1, "the follower installed a snapshot");
        }
    }
}
