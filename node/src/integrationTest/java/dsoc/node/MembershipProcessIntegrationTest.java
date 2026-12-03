package dsoc.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.client.DsocClient;
import dsoc.client.DsocException;
import dsoc.consensus.ClusterGroup;
import dsoc.consensus.CoordinationMessages;
import dsoc.consensus.MembershipAdmin;
import dsoc.core.config.ClusterMember;
import dsoc.core.config.NodeConfig;
import dsoc.protocol.statemachine.v1.StateDigest;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.util.TimeDuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * ROADMAP M9 exit criterion with real {@code dsoc-node} processes: a fourth node joins while
 * clients write through the client API, and catches up by installing a snapshot because the
 * leader has purged the log it would need.
 */
@Timeout(240)
class MembershipProcessIntegrationTest {

    @TempDir
    Path dir;

    private static Map<Long, InetSocketAddress> clientAddresses(NodeProcesses nodes, int count) throws Exception {
        final Map<Long, InetSocketAddress> addresses = new TreeMap<>();
        for (long id = 1; id <= count; id++) {
            final NodeConfig config = nodes.config(id);
            addresses.put(id, new InetSocketAddress(config.clientListen().host(), config.clientListen().port()));
        }
        return addresses;
    }

    /** A Ratis client that knows every member, including joined ones (for per-node digests). */
    private static RaftClient raftClient(NodeConfig config) {
        return RaftClient.newBuilder()
                .setProperties(new RaftProperties())
                .setRaftGroup(ClusterGroup.group(config))
                .setRetryPolicy(RetryPolicies.retryUpToMaximumCountWithFixedSleep(50, TimeDuration.valueOf(100, TimeUnit.MILLISECONDS)))
                .build();
    }

    private static StateDigest digestAt(RaftClient client, long id, long minIndex) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() < deadline) {
            try {
                final RaftClientReply reply = client.io().sendStaleRead(CoordinationMessages.digest(), minIndex, ClusterGroup.peerId(id));
                if (reply.isSuccess()) {
                    return CoordinationMessages.queryResult(reply.getMessage()).getStateDigest();
                }
            } catch (IOException notYet) {
                // Not caught up.
            }
            Thread.sleep(200);
        }
        throw new AssertionError("node " + id + " did not reach index " + minIndex);
    }

    @Test
    void aFourthNodeJoinsUnderLoadAndCatchesUpViaASnapshot() throws Throwable {
        try (NodeProcesses nodes = new NodeProcesses(dir, 3, "snapshot_threshold = 50\nlog_segment_kib = 64\n")) {
            try {
                nodes.startAll(true);
                for (long id = 1; id <= 3; id++) {
                    nodes.awaitRunning(id, 60);
                }
                final String clusterId = nodes.config(1).clusterId();
                try (DsocClient preload = new DsocClient(clusterId, clientAddresses(nodes, 3), DsocClient.Options.DEFAULTS)) {
                    for (int i = 0; i < 3_000; i++) {
                        preload.write("k" + (i % 64), "v" + i); // Enough for snapshots and purged segments.
                    }
                }

                // Load through the client API while the fourth node joins.
                final AtomicBoolean stop = new AtomicBoolean();
                final AtomicLong acknowledged = new AtomicLong();
                final Thread load = Thread.ofPlatform().start(() -> {
                    try (DsocClient client = new DsocClient(clusterId, clientAddresses(nodes, 3), DsocClient.Options.DEFAULTS)) {
                        for (int i = 0; !stop.get(); i++) {
                            try {
                                client.write("load" + (i % 32), "v" + i);
                                acknowledged.incrementAndGet();
                            } catch (DsocException e) {
                                // Keep going.
                            }
                        }
                    } catch (Exception e) {
                        throw new IllegalStateException(e);
                    }
                });

                final long joining = nodes.addNodeConfig();
                nodes.start(joining, true);
                nodes.awaitRunning(joining, 60);
                final NodeConfig joiningConfig = nodes.config(joining);
                final long beforeAdd = acknowledged.get();
                final long started = System.nanoTime();
                try (MembershipAdmin admin = new MembershipAdmin(nodes.config(1))) {
                    assertTrue(admin.add(new ClusterMember(joining, joiningConfig.peerListen())));
                    assertEquals(List.of(1L, 2L, 3L, 4L), admin.members().stream().map(ClusterMember::id).toList());
                }
                final long addMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                Thread.sleep(1_000);
                stop.set(true);
                load.join();

                final long last;
                try (DsocClient client = new DsocClient(clusterId, clientAddresses(nodes, 4), DsocClient.Options.DEFAULTS)) {
                    client.write("done", "yes");
                    last = client.clusterStatus().appliedIndex();
                }
                try (RaftClient raft = raftClient(joiningConfig)) {
                    final StateDigest expected = digestAt(raft, 1, last);
                    for (long id = 2; id <= 4; id++) {
                        final StateDigest digest = digestAt(raft, id, last);
                        assertEquals(expected.getSha256(), digest.getSha256(), "node " + id + " diverged");
                    }
                }
                assertTrue(nodes.logs().contains("installed snapshot from the leader"), "node 4 caught up via a snapshot");
                assertTrue(acknowledged.get() > beforeAdd, "writes were acknowledged during the change");
                System.err.printf("membership: node %d added in %d ms under load; %d writes acknowledged during the run%n",
                        joining, addMillis, acknowledged.get());
            } catch (Throwable t) {
                nodes.dumpLogs(System.err);
                throw t;
            }
        }
    }

    /** A removed node exits with status 78, so a supervisor can be told not to restart it. */
    @Test
    void aRemovedNodeExitsWithItsOwnStatus() throws Throwable {
        try (NodeProcesses nodes = new NodeProcesses(dir, 3, 10_000)) {
            try {
                nodes.startAll(true);
                for (long id = 1; id <= 3; id++) {
                    nodes.awaitRunning(id, 60);
                }
                final long joining = nodes.addNodeConfig();
                final Process process = nodes.start(joining, true);
                nodes.awaitRunning(joining, 60);
                try (MembershipAdmin admin = new MembershipAdmin(nodes.config(1))) {
                    assertTrue(admin.add(new ClusterMember(joining, nodes.config(joining).peerListen())));
                    assertTrue(admin.remove(joining));
                }
                assertTrue(process.waitFor(60, TimeUnit.SECONDS), "the removed node exited");
                assertEquals(78, process.exitValue());
                assertTrue(nodes.logs().contains("removed from the group"), "it said why");
            } catch (Throwable t) {
                nodes.dumpLogs(System.err);
                throw t;
            }
        }
    }
}
