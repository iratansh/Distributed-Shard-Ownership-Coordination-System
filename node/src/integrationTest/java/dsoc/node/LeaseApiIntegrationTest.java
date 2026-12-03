package dsoc.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.client.DsocClient;
import dsoc.client.LeaseGrant;
import dsoc.client.LeaseOwner;
import dsoc.client.OwnershipWatcher;
import dsoc.core.config.NodeConfig;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Leases, fencing tokens and ownership watches through the client API (ROADMAP M7). */
@Timeout(180)
class LeaseApiIntegrationTest {

    @TempDir
    Path dir;

    private NodeProcesses started() throws IOException, InterruptedException {
        final NodeProcesses nodes = new NodeProcesses(dir, 3, 10_000);
        nodes.startAll(true);
        for (long id = 1; id <= 3; id++) {
            nodes.awaitRunning(id, 60);
        }
        return nodes;
    }

    private static Map<Long, InetSocketAddress> addresses(NodeProcesses nodes) throws Exception {
        final Map<Long, InetSocketAddress> addresses = new TreeMap<>();
        for (long id = 1; id <= 3; id++) {
            final NodeConfig config = nodes.config(id);
            addresses.put(id, new InetSocketAddress(config.clientListen().host(), config.clientListen().port()));
        }
        return addresses;
    }

    private static DsocClient client(NodeProcesses nodes) throws Exception {
        return new DsocClient(nodes.config(1).clusterId(), addresses(nodes), DsocClient.Options.DEFAULTS);
    }

    @Test
    void leasesHaveOneOwnerAndLaterGrantsHaveHigherTokens() throws Throwable {
        try (NodeProcesses nodes = started();
                DsocClient alice = client(nodes);
                DsocClient bob = client(nodes)) {
            try {
                final long before = System.nanoTime();
                final LeaseGrant lease = alice.acquireLease("db", "alice", Duration.ofSeconds(10)).orElseThrow();
                final long after = System.nanoTime();
                assertTrue(lease.token() > 0);
                assertTrue(lease.isValid());
                // The window is 10 s minus the margin (2 % + 100 ms), counted from when the request was sent.
                final long windowStart = lease.validUntilNanos() - TimeUnit.MILLISECONDS.toNanos(9_700);
                assertTrue(windowStart - before >= 0 && after - windowStart >= 0,
                        "the window starts when the request was sent");

                assertEquals(Optional.empty(), bob.acquireLease("db", "bob", Duration.ofSeconds(10)));
                assertEquals(Optional.of(new LeaseOwner("db", "alice", lease.token(), 10_000)), bob.getOwner("db"));

                final LeaseGrant renewed = alice.renewLease(lease).orElseThrow();
                assertEquals(lease.token(), renewed.token());
                assertTrue(alice.releaseLease(renewed));
                assertFalse(alice.releaseLease(renewed), "already released");
                assertEquals(Optional.empty(), bob.getOwner("db"));
                assertEquals(Optional.empty(), alice.renewLease(renewed), "a released lease cannot be renewed");

                final LeaseGrant bobs = bob.acquireLease("db", "bob", Duration.ofSeconds(10)).orElseThrow();
                assertTrue(bobs.token() > lease.token(), "a later grant has a higher fencing token");
            } catch (Throwable t) {
                nodes.dumpLogs(System.err);
                throw t;
            }
        }
    }

    @Test
    void aWatcherSeesEveryOwnershipChange() throws Throwable {
        try (NodeProcesses nodes = started();
                DsocClient alice = client(nodes);
                DsocClient bob = client(nodes)) {
            final BlockingQueue<Optional<LeaseOwner>> events = new LinkedBlockingQueue<>();
            try (var _ = new OwnershipWatcher(
                    nodes.config(1).clusterId(), addresses(nodes), "db", (owner, index) -> events.add(owner))) {
                assertEquals(Optional.empty(), events.poll(10, TimeUnit.SECONDS), "starts free");

                final LeaseGrant lease = alice.acquireLease("db", "alice", Duration.ofSeconds(10)).orElseThrow();
                assertEquals("alice", events.poll(10, TimeUnit.SECONDS).orElseThrow().owner());
                alice.releaseLease(lease);
                assertEquals(Optional.empty(), events.poll(10, TimeUnit.SECONDS));
                final LeaseGrant bobs = bob.acquireLease("db", "bob", Duration.ofSeconds(10)).orElseThrow();
                final LeaseOwner seen = events.poll(10, TimeUnit.SECONDS).orElseThrow();
                assertEquals("bob", seen.owner());
                assertEquals(bobs.token(), seen.token());
            } catch (Throwable t) {
                nodes.dumpLogs(System.err);
                throw t;
            }
        }
    }

    /**
     * A lease outlives a SIGKILL of the leader: the new leader waits out its whole duration before
     * expiring it, and the next holder gets a higher token.
     */
    @Test
    void aLeaseSurvivesALeaderCrashAndThenExpires() throws Throwable {
        try (NodeProcesses nodes = started();
                DsocClient alice = client(nodes);
                DsocClient bob = client(nodes)) {
            try {
                final LeaseGrant lease = alice.acquireLease("db", "alice", Duration.ofSeconds(3)).orElseThrow();
                final long leader = alice.connectedNode();
                final long killed = System.nanoTime();
                nodes.kill(leader);

                assertEquals(Optional.empty(), bob.acquireLease("db", "bob", Duration.ofSeconds(3)), "still held");
                Optional<LeaseGrant> bobs = Optional.empty();
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                while (bobs.isEmpty() && System.nanoTime() < deadline) {
                    Thread.sleep(100);
                    bobs = bob.acquireLease("db", "bob", Duration.ofSeconds(3));
                }
                final long acquiredAfterMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - killed);
                assertTrue(bobs.isPresent(), "the lease expired eventually");
                assertTrue(acquiredAfterMs >= 3_000, "the new leader waited out the lease: " + acquiredAfterMs + " ms");
                assertTrue(bobs.get().token() > lease.token());
            } catch (Throwable t) {
                nodes.dumpLogs(System.err);
                throw t;
            }
        }
    }
}
