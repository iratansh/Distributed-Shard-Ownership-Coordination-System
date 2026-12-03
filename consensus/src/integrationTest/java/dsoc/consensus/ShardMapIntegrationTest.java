package dsoc.consensus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.protocol.statemachine.v1.CommandResult;
import dsoc.protocol.statemachine.v1.MemberLease;
import dsoc.protocol.statemachine.v1.ShardAssignment;
import dsoc.protocol.statemachine.v1.ShardMapState;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.Message;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Shard map expiry decided by the leader's timers (ROADMAP M8), with real Ratis servers. */
@Timeout(90)
class ShardMapIntegrationTest {

    @TempDir
    Path dataRoot;

    private static CommandResult send(RaftClient client, Message message) throws IOException {
        return CoordinationMessages.commandResult(client.io().send(message).getMessage());
    }

    private static ShardMapState map(RaftClient client, String name) throws IOException {
        return CoordinationMessages.queryResult(client.io().sendReadOnly(CoordinationMessages.getShardMap(name)).getMessage())
                .getShardMap();
    }

    private static long owned(ShardMapState map, String member) {
        return map.getShardsList().stream().filter(s -> s.getOwner().equals(member)).count();
    }

    /** Keeps renewing a membership on a background thread until stopped. */
    private static Thread renewer(RaftClient client, String map, MemberLease member, AtomicBoolean stop) {
        return Thread.ofPlatform().start(() -> {
            while (!stop.get()) {
                try {
                    send(client, CoordinationMessages.renewMembership(map, member.getMember(), member.getToken()));
                    Thread.sleep(300);
                } catch (IOException | InterruptedException e) {
                    return;
                }
            }
        });
    }

    @Test
    void aSilentMemberIsExpiredAndItsShardsMoveToTheOthers() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            final RaftClient client = cluster.client();
            send(client, CoordinationMessages.createShardMap("m", 64, 64));
            final MemberLease a = send(client, CoordinationMessages.joinShardMap("m", "a", 1_500)).getMembership().getMember();
            final AtomicBoolean stop = new AtomicBoolean();
            final Thread renewing = renewer(client, "m", a, stop);
            try {
                final long joined = System.nanoTime();
                send(client, CoordinationMessages.joinShardMap("m", "b", 1_500));
                // b never renews and never acknowledges, so a's handoffs to b time out, and then b expires.
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (map(client, "m").getMembersCount() > 1 && System.nanoTime() < deadline) {
                    Thread.sleep(50);
                }
                final long expiredAfter = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - joined);
                final ShardMapState after = map(client, "m");
                assertEquals(1, after.getMembersCount(), "b expired");
                assertTrue(expiredAfter >= 1_500, "expired after " + expiredAfter + " ms");
                assertEquals(64, owned(after, "a"), "every shard is a's again");
                assertTrue(after.getShardsList().stream().allMatch(s -> s.getState() == ShardAssignment.State.OWNED));
            } finally {
                stop.set(true);
                renewing.join();
            }
        }
    }

    @Test
    void anOwnerThatNeverAcknowledgesLosesTheShardAfterItsMembershipDuration() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            final RaftClient client = cluster.client();
            send(client, CoordinationMessages.createShardMap("m", 64, 64));
            final MemberLease a = send(client, CoordinationMessages.joinShardMap("m", "a", 2_000)).getMembership().getMember();
            final AtomicBoolean stop = new AtomicBoolean();
            final Thread renewA = renewer(client, "m", a, stop);
            final MemberLease b = send(client, CoordinationMessages.joinShardMap("m", "b", 10_000)).getMembership().getMember();
            final Thread renewB = renewer(client, "m", b, stop);
            try {
                final long started = System.nanoTime();
                final long handingOff = map(client, "m").getShardsList().stream()
                        .filter(s -> s.getState() == ShardAssignment.State.HANDING_OFF).count();
                assertTrue(handingOff > 0);
                // a is alive but never acknowledges: the handoffs expire after a's 2 s duration.
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (map(client, "m").getShardsList().stream().anyMatch(s -> s.getState() == ShardAssignment.State.HANDING_OFF)
                        && System.nanoTime() < deadline) {
                    Thread.sleep(50);
                }
                final long tookMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                assertTrue(tookMs >= 2_000, "handoffs expired after " + tookMs + " ms");
                assertEquals(2, map(client, "m").getMembersCount(), "both members are still alive");
                assertEquals(handingOff, owned(map(client, "m"), "b"));
            } finally {
                stop.set(true);
                renewA.join();
                renewB.join();
            }
        }
    }

    @Test
    void acknowledgedHandoffsCompleteAtOnce() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            final RaftClient client = cluster.client();
            send(client, CoordinationMessages.createShardMap("m", 16, 16));
            send(client, CoordinationMessages.joinShardMap("m", "a", 60_000));
            send(client, CoordinationMessages.joinShardMap("m", "b", 60_000));
            for (final ShardAssignment shard : map(client, "m").getShardsList()) {
                if (shard.getState() == ShardAssignment.State.HANDING_OFF) {
                    assertTrue(send(client, CoordinationMessages.acknowledgeHandoff("m", shard.getShard(), shard.getToken()))
                            .getShardMapChanged().getApplied());
                }
            }
            final ShardMapState map = map(client, "m");
            assertTrue(map.getShardsList().stream().allMatch(s -> s.getState() == ShardAssignment.State.OWNED));
            assertEquals(16, owned(map, "a") + owned(map, "b"));
            final long leader = cluster.awaitLeader();
            assertEquals(2, cluster.stateMachine(leader).timedLeases().get(5, TimeUnit.SECONDS), "two memberships timed");
        }
    }
}
