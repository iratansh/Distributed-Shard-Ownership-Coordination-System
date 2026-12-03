package dsoc.chaos;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import dsoc.chaos.cluster.DockerCluster;
import dsoc.chaos.lease.LeaseChecker;
import dsoc.chaos.lease.LeaseWorkload;
import dsoc.chaos.nemesis.Nemesis;
import dsoc.client.DsocClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * ROADMAP M7 exit criterion: under partitions, process pauses and crashes of cluster nodes, and
 * "GC pauses" of lease holders, no two holders' validity windows overlap, and the fenced resource
 * never accepts a stale token after a newer one. See {@link LeaseWorkload} and
 * {@link LeaseChecker}. Needs Docker; skipped without it.
 */
@Timeout(value = 30, unit = TimeUnit.MINUTES)
class LeaseChaosIntegrationTest {

    private static final int HOLDERS = 4;
    private static final Duration LEASE = Duration.ofSeconds(2);

    @Test
    void leaseHoldersNeverOverlapAndTheFencedResourceNeverGoesBack() throws Exception {
        assumeTrue(DockerCluster.dockerAvailable(), "Docker is not available; skipping the chaos test");
        final long seed = Long.getLong("dsoc.chaos.seed", System.nanoTime());
        final long seconds = Long.getLong("dsoc.chaos.seconds", 30);
        final Path workDir = Path.of(System.getProperty("dsoc.chaos.workDir")).resolve("lease-" + seed);
        System.err.printf("lease chaos: seed=%d duration=%ds workDir=%s%n", seed, seconds, workDir);

        try (DockerCluster cluster = new DockerCluster(
                Path.of(System.getProperty("dsoc.sourceDir")), Path.of(System.getProperty("dsoc.node.install")),
                workDir, 3, 100)) {
            try {
                for (final long id : cluster.nodeIds()) {
                    cluster.start(id, true);
                }
                cluster.awaitLeader(60);
                final LeaseWorkload workload =
                        new LeaseWorkload(HOLDERS, LEASE, () -> cluster.dsocClient(DsocClient.Options.DEFAULTS));
                final Nemesis nemesis = new Nemesis(cluster, seed);

                workload.start(seed);
                try {
                    nemesis.run(TimeUnit.SECONDS.toMillis(seconds));
                } finally {
                    cluster.heal();
                    for (final long id : cluster.nodeIds()) {
                        if (!cluster.isRunning(id)) {
                            cluster.start(id, false);
                        }
                    }
                }
                Thread.sleep(5_000);
                workload.stop();

                final List<LeaseChecker.Grant> grants = workload.grants();
                final List<LeaseChecker.Write> writes = workload.acceptedWrites();
                final List<String> violations = LeaseChecker.check(grants, writes);
                final String report = "seed " + seed + "\n"
                        + "grants " + grants.size() + ", accepted writes " + writes.size()
                        + ", stale writes rejected " + workload.rejectedWrites()
                        + ", holder pauses " + workload.pauses() + "\n"
                        + "violations " + violations.size() + "\n"
                        + violations.stream().map(v -> "  " + v).collect(Collectors.joining("\n"))
                        + "\nfaults (" + nemesis.events().size() + "):\n"
                        + nemesis.events().stream().map(e -> "  " + e).collect(Collectors.joining("\n")) + "\n";
                Files.writeString(workDir.resolve("report.txt"), report, StandardCharsets.UTF_8);
                System.err.print("lease chaos: " + report);

                assertEquals(List.of(), violations);
                assertTrue(grants.size() >= 5, "ownership changed hands: " + grants.size() + " grants");
                assertTrue(writes.size() >= 20, "holders wrote: " + writes.size());
                assertTrue(workload.pauses() > 0, "some holder paused past its lease");
                for (final long id : cluster.nodeIds()) {
                    assertTrue(cluster.isRunning(id), "node " + id + " is still running");
                }
            } catch (Throwable t) {
                System.err.println("lease chaos test failed with seed " + seed + "; logs in " + workDir);
                throw t;
            }
        }
    }

    /**
     * Negative control: holders that trust their leases 2 s longer than the cluster said must be
     * caught, because a paused holder's lease expires and is re-granted while it still believes
     * it may act.
     */
    @Test
    void detectsHoldersThatOvertrustTheirLeases() throws Exception {
        assumeTrue(DockerCluster.dockerAvailable(), "Docker is not available; skipping the chaos test");
        final Path workDir = Path.of(System.getProperty("dsoc.chaos.workDir")).resolve("lease-overtrust-" + System.nanoTime());
        try (DockerCluster cluster = new DockerCluster(
                Path.of(System.getProperty("dsoc.sourceDir")), Path.of(System.getProperty("dsoc.node.install")),
                workDir, 3, 100)) {
            for (final long id : cluster.nodeIds()) {
                cluster.start(id, true);
            }
            cluster.awaitLeader(60);
            final LeaseWorkload workload = new LeaseWorkload(
                    HOLDERS, LEASE, Duration.ofSeconds(2), () -> cluster.dsocClient(DsocClient.Options.DEFAULTS));
            workload.start(42);
            Thread.sleep(30_000); // No faults needed: holders' own pauses let their leases expire.
            workload.stop();
            // Only complete data: a grant is recorded when its holder stops using it.
            final List<String> violations = LeaseChecker.check(workload.grants(), workload.acceptedWrites());
            System.err.printf("lease chaos: negative control: %d grants, %d pauses, %d violations%n",
                    workload.grants().size(), workload.pauses(), violations.size());
            assertTrue(!violations.isEmpty(), "over-trusting holders were not caught");
            System.err.println("lease chaos: negative control caught: " + violations.get(0));
        }
    }
}
