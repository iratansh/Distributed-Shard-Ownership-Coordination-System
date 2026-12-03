package dsoc.consensus;

import static dsoc.consensus.CounterStateMachine.GET;
import static dsoc.consensus.CounterStateMachine.INCREMENT;
import static dsoc.consensus.CounterStateMachine.command;
import static dsoc.consensus.CounterStateMachine.parseValue;
import static dsoc.consensus.LocalCluster.eventually;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.core.logging.Logger;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.RaftClientReply;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Elections, replication and recovery with three real Ratis servers over loopback gRPC. */
@Timeout(60)
class ConsensusServerIntegrationTest {

    @TempDir
    Path dataRoot;

    private static long increment(RaftClient client) throws IOException {
        final RaftClientReply reply = client.io().send(command(INCREMENT));
        assertTrue(reply.isSuccess(), reply::toString);
        return parseValue(reply.getMessage());
    }

    private static void allReach(LocalCluster cluster, Iterable<Long> nodeIds, long value) throws InterruptedException {
        for (final long id : nodeIds) {
            eventually("node " + id + " applies value " + value, () -> cluster.stateMachine(id).value() == value);
        }
    }

    @Test
    void formsAGroupAndReplicatesWritesToEveryMember() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            cluster.awaitLeader();
            final RaftClient client = cluster.client();

            for (long expected = 1; expected <= 5; expected++) {
                assertEquals(expected, increment(client));
            }

            allReach(cluster, cluster.nodeIds(), 5);
            assertEquals(5, parseValue(client.io().sendReadOnly(command(GET)).getMessage()));
            assertTrue(Files.isDirectory(ConsensusServer.groupStorageDir(cluster.config(1))));
        }
    }

    @Test
    void leaderShutdownElectsANewLeaderAndKeepsCommittedWrites() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            cluster.awaitLeader();
            final RaftClient client = cluster.client();
            for (int i = 0; i < 3; i++) {
                increment(client);
            }

            final long oldLeader = cluster.awaitLeader();
            cluster.stop(oldLeader);

            assertEquals(4, increment(client)); // Succeeds once a new leader is elected.
            final long newLeader = cluster.awaitLeader();
            assertNotEquals(oldLeader, newLeader);
            assertEquals(5, increment(client));
            allReach(cluster, cluster.nodeIds().stream().filter(id -> id != oldLeader).toList(), 5);
        }
    }

    @Test
    void restartedFollowerCatchesUpFromItsLogAndTheLeader() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            final long leader = cluster.awaitLeader();
            final long follower = cluster.nodeIds().stream().filter(id -> id != leader).findFirst().orElseThrow();
            final RaftClient client = cluster.client();
            increment(client);
            increment(client);
            allReach(cluster, cluster.nodeIds(), 2);

            cluster.stop(follower);
            for (int i = 0; i < 3; i++) {
                increment(client); // A majority (two of three) is still available.
            }

            cluster.start(follower, false);
            allReach(cluster, List.of(follower), 5);
        }
    }

    @Test
    void wholeClusterRestartRecoversCommittedState() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            cluster.awaitLeader();
            final RaftClient before = cluster.client();
            for (int i = 0; i < 4; i++) {
                increment(before);
            }

            for (final long id : cluster.nodeIds()) {
                cluster.stop(id);
            }
            cluster.startAll(false);
            cluster.awaitLeader();
            final RaftClient after = cluster.client();

            assertEquals(4, parseValue(after.io().sendReadOnly(command(GET)).getMessage()));
            assertEquals(5, increment(after));
        }
    }

    @Test
    void unknownCommandsFailOnEveryReplicaWithoutStoppingTheGroup() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            cluster.awaitLeader();
            final RaftClient client = cluster.client();

            assertThrows(IOException.class, () -> client.io().send(command("DECREMENT")));
            assertEquals(1, increment(client));
            allReach(cluster, cluster.nodeIds(), 1);
        }
    }

    @Test
    void refusesToStartWithoutStorageUnlessFormatting() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            final IllegalStateException missing = assertThrows(
                    IllegalStateException.class,
                    () -> ConsensusServer.start(
                            cluster.config(1), LocalCluster.FAST_ELECTIONS,
                            new CounterStateMachine(Logger.disabled()), false, Logger.disabled()));
            assertTrue(missing.getMessage().contains("no Raft storage"), missing.getMessage());

            cluster.start(1, true);
            cluster.stop(1);

            final IllegalStateException existing = assertThrows(
                    IllegalStateException.class,
                    () -> ConsensusServer.start(
                            cluster.config(1), LocalCluster.FAST_ELECTIONS,
                            new CounterStateMachine(Logger.disabled()), true, Logger.disabled()));
            assertTrue(existing.getMessage().contains("refusing to format"), existing.getMessage());
        }
    }
}
