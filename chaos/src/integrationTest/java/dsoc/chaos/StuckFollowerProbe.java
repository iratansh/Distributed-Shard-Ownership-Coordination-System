package dsoc.chaos;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

import dsoc.chaos.cluster.DockerCluster;
import dsoc.client.DsocClient;
import dsoc.client.DsocException;
import dsoc.consensus.CoordinationMessages;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.RaftClientReply;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * Tries to reproduce a follower that never catches up after a partition heals (seen once in the
 * M6 chaos runs; see docs/failure-testing.md). Repeatedly isolates a follower under a heavy write
 * load, heals, and checks that it catches up. Not part of the build: run with
 * {@code ./gradlew :chaos:integrationTest --tests '*StuckFollowerProbe*' -Pchaos.probe=true}.
 */
@EnabledIfSystemProperty(named = "dsoc.chaos.probe", matches = "true")
@Timeout(value = 30, unit = TimeUnit.MINUTES)
class StuckFollowerProbe {

    private static final int ROUNDS = 12;

    @Test
    void isolatedFollowersCatchUpAfterHealing() throws Exception {
        assumeTrue(DockerCluster.dockerAvailable(), "Docker is not available");
        final Path workDir = Path.of(System.getProperty("dsoc.chaos.workDir")).resolve("probe-" + System.nanoTime());
        try (DockerCluster cluster = new DockerCluster(
                Path.of(System.getProperty("dsoc.sourceDir")), Path.of(System.getProperty("dsoc.node.install")),
                workDir, 3, 100)) {
            for (final long id : cluster.nodeIds()) {
                cluster.start(id, true);
            }
            final RaftClient raft = cluster.client();
            cluster.awaitLeader(60);
            final AtomicBoolean stop = new AtomicBoolean();
            final List<Thread> writers = new ArrayList<>();
            for (int w = 0; w < 5; w++) {
                final int writer = w;
                writers.add(Thread.ofPlatform().start(() -> {
                    try (DsocClient client = cluster.dsocClient(DsocClient.Options.DEFAULTS)) {
                        for (int i = 0; !stop.get(); i++) {
                            try {
                                client.write("k" + writer, "v" + i);
                            } catch (DsocException e) {
                                // Keep going.
                            }
                        }
                    }
                }));
            }
            int stuck = 0;
            try {
                for (int round = 1; round <= ROUNDS; round++) {
                    final long leader = cluster.awaitLeader(60);
                    final long follower = leader % 3 + 1;
                    cluster.partition(Set.of(follower));
                    Thread.sleep(6_000);
                    cluster.heal();
                    final boolean caughtUp = caughtUp(raft, follower, leader, 20);
                    System.err.printf("probe: round %d isolated follower %d (leader %d): %s%n",
                            round, follower, leader, caughtUp ? "caught up" : "STUCK");
                    if (!caughtUp) {
                        stuck++;
                    }
                }
            } finally {
                stop.set(true);
                for (final Thread writer : writers) {
                    writer.join();
                }
            }
            System.err.printf("probe: %d of %d rounds left a follower stuck; logs in %s%n", stuck, ROUNDS, workDir);
        }
    }

    /** Whether {@code follower} reaches the leader's applied index within {@code seconds}. */
    private static boolean caughtUp(RaftClient raft, long follower, long leader, long seconds) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (System.nanoTime() < deadline) {
            final long target = applied(raft, leader);
            if (target > 0 && applied(raft, follower) >= target) {
                return true;
            }
            Thread.sleep(500);
        }
        return false;
    }

    private static long applied(RaftClient raft, long id) {
        try {
            final RaftClientReply reply = raft.io().sendStaleRead(CoordinationMessages.digest(), 0, DockerCluster.peerId(id));
            return reply.isSuccess()
                    ? CoordinationMessages.queryResult(reply.getMessage()).getStateDigest().getLastCommandIndex()
                    : -1;
        } catch (IOException e) {
            return -1;
        }
    }
}
