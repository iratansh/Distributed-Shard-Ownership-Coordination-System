package dsoc.consensus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.protocol.statemachine.v1.CommandResult;
import dsoc.protocol.statemachine.v1.Lease;
import dsoc.protocol.statemachine.v1.Owner;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.RaftClientReply;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Lease expiry decided by the leader's timers (ROADMAP M7, ADR-0010), with real Ratis servers. */
@Timeout(90)
class LeaseIntegrationTest {

    @TempDir
    Path dataRoot;

    private static Lease acquire(RaftClient client, String resource, long durationMs) throws IOException {
        final RaftClientReply reply = client.io().send(CoordinationMessages.acquireLease(resource, "tester", durationMs));
        final CommandResult result = CoordinationMessages.commandResult(reply.getMessage());
        assertTrue(result.hasLease(), result::toString);
        return result.getLease();
    }

    private static Owner owner(RaftClient client, String resource) throws IOException {
        final RaftClientReply reply = client.io().sendReadOnly(CoordinationMessages.getOwner(resource));
        return CoordinationMessages.queryResult(reply.getMessage()).getOwner();
    }

    /** Polls until the resource is free; returns System.nanoTime() of the first read that saw it free. */
    private static long awaitFree(RaftClient client, String resource) throws IOException, InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            if (!owner(client, resource).getHeld()) {
                return System.nanoTime();
            }
            Thread.sleep(20);
        }
        throw new AssertionError(resource + " was never released");
    }

    private static long millisSince(long startNanos, long endNanos) {
        return TimeUnit.NANOSECONDS.toMillis(endNanos - startNanos);
    }

    @Test
    void anUnrenewedLeaseExpiresNoEarlierThanItsDuration() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            final RaftClient client = cluster.client();
            acquire(client, "warmup", 60_000); // Elect a leader first.

            final long sent = System.nanoTime();
            final Lease lease = acquire(client, "db", 1_500);
            final long free = awaitFree(client, "db");

            assertTrue(millisSince(sent, free) >= 1_500, "expired after " + millisSince(sent, free) + " ms");
            assertTrue(millisSince(sent, free) < 5_000, "expired after " + millisSince(sent, free) + " ms");
            final Lease next = acquire(client, "db", 1_500);
            assertTrue(next.getToken() > lease.getToken(), "the next owner gets a higher fencing token");
        }
    }

    @Test
    void renewedLeasesStayHeld() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            final RaftClient client = cluster.client();
            final Lease lease = acquire(client, "db", 1_500);

            final long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
            while (System.nanoTime() < end) {
                Thread.sleep(300);
                final CommandResult renewed = CoordinationMessages.commandResult(
                        client.io().send(CoordinationMessages.renewLease("db", lease.getToken())).getMessage());
                assertEquals(lease.getToken(), renewed.getLease().getToken(), renewed::toString);
                assertTrue(owner(client, "db").getHeld());
            }
            final long leader = cluster.awaitLeader();
            assertEquals(1, cluster.stateMachine(leader).timedLeases().get(5, TimeUnit.SECONDS));
            for (final long id : cluster.running()) {
                if (id != leader) {
                    assertEquals(0, cluster.stateMachine(id).timedLeases().get(5, TimeUnit.SECONDS), "only the leader times leases");
                }
            }
            awaitFree(client, "db");
        }
    }

    /**
     * A new leader cannot know when its predecessor last saw a renewal, so it must wait a full
     * lease duration from when it takes over. The old leader stops halfway through the lease: had
     * the new leader inherited the old deadline, the lease would end about 1.5 s after the stop.
     */
    @Test
    void aNewLeaderWaitsOutEveryLeaseBeforeExpiringIt() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            final RaftClient client = cluster.client();
            acquire(client, "warmup", 60_000);

            acquire(client, "db", 3_000);
            Thread.sleep(1_500);
            final long oldLeader = cluster.awaitLeader();
            final long stopped = System.nanoTime();
            cluster.stop(oldLeader);
            final long free = awaitFree(client, "db");

            assertTrue(millisSince(stopped, free) >= 3_000,
                    "the lease ended " + millisSince(stopped, free) + " ms after the leader stopped");
        }
    }

    @Test
    void releasingEndsTheLeaseAtOnce() throws Exception {
        try (LocalCluster cluster = new LocalCluster(dataRoot, 3)) {
            cluster.startAll(true);
            final RaftClient client = cluster.client();
            final Lease lease = acquire(client, "db", 60_000);
            final CommandResult released = CoordinationMessages.commandResult(
                    client.io().send(CoordinationMessages.releaseLease("db", lease.getToken())).getMessage());
            assertTrue(released.getLeaseEnded().getEnded());
            assertTrue(!owner(client, "db").getHeld());
            final long leader = cluster.awaitLeader();
            assertEquals(0, cluster.stateMachine(leader).timedLeases().get(5, TimeUnit.SECONDS));
        }
    }
}
