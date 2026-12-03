package dsoc.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.client.ClusterStatusView;
import dsoc.client.DsocClient;
import dsoc.client.ShardMapView;
import dsoc.client.ShardWorker;
import dsoc.core.config.NodeConfig;
import dsoc.sharding.Rendezvous;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * ROADMAP M8 exit criterion, with real {@code dsoc-node} processes and in-process workers: after a
 * worker crashes, exactly its shards move (the theoretical minimum), the time each moved shard has
 * no owner is bounded and measured, and no two workers' ownership of a shard ever overlaps. A
 * joining worker takes its shards through rate-limited handoffs.
 */
@Timeout(240)
class ShardingIntegrationTest {

    private static final String MAP = "orders";
    private static final int SHARDS = 64;
    private static final int MAX_MOVES = 8;
    private static final Duration MEMBERSHIP = Duration.ofSeconds(3);

    @TempDir
    Path dir;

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

    private static ShardWorker worker(NodeProcesses nodes, String name) throws Exception {
        return new ShardWorker(client(nodes), MAP, name, MEMBERSHIP, new ShardWorker.Listener() {
            @Override
            public void shardAssigned(int shard, long token) {}

            @Override
            public void shardRevoked(int shard) {}
        }).start();
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting until " + what);
            }
            Thread.sleep(100);
        }
    }

    /** Every shard OWNED by its rendezvous owner among {@code workers}, and each worker holds its own. */
    private static boolean settled(DsocClient admin, List<ShardWorker> workers) {
        try {
            final ShardMapView map = admin.getShardMap(MAP);
            final List<String> names = workers.stream().map(ShardWorker::member).sorted().toList();
            if (!map.members().equals(names)) {
                return false;
            }
            for (final ShardMapView.Assignment shard : map.shards()) {
                final String target = Rendezvous.owner(MAP, shard.shard(), names).orElseThrow();
                if (shard.state() != ShardMapView.State.OWNED || !shard.owner().equals(target)) {
                    return false;
                }
            }
            for (final ShardWorker worker : workers) {
                final List<Integer> expected = map.shards().stream()
                        .filter(s -> s.owner().equals(worker.member())).map(ShardMapView.Assignment::shard).toList();
                if (!worker.ownedShards().equals(expected)) {
                    return false;
                }
            }
            return true;
        } catch (Exception notYet) {
            return false;
        }
    }

    /** Checks that no two workers' ownership of a shard overlaps; returns the gaps between owners, in ms, per shard. */
    private static Map<Integer, List<Long>> checkNoOverlapAndMeasureGaps(List<ShardWorker> workers) {
        final Map<Integer, List<ShardWorker.Ownership>> byShard = new HashMap<>();
        for (final ShardWorker worker : workers) {
            worker.history().forEach(o -> byShard.computeIfAbsent(o.shard(), s -> new ArrayList<>()).add(o));
        }
        final Map<Integer, List<Long>> gaps = new HashMap<>();
        byShard.forEach((shard, intervals) -> {
            intervals.sort(Comparator.comparingLong(ShardWorker.Ownership::startNanos));
            for (int i = 1; i < intervals.size(); i++) {
                final ShardWorker.Ownership earlier = intervals.get(i - 1);
                final ShardWorker.Ownership later = intervals.get(i);
                assertTrue(earlier.endNanos() - later.startNanos() <= 0, "shard " + shard + ": token " + earlier.token()
                        + " was still owned when token " + later.token() + " was granted");
                assertTrue(later.token() > earlier.token(), "shard " + shard + ": tokens increase");
                gaps.computeIfAbsent(shard, s -> new ArrayList<>())
                        .add(TimeUnit.NANOSECONDS.toMillis(later.startNanos() - earlier.endNanos()));
            }
        });
        return gaps;
    }

    @Test
    void aCrashedWorkersShardsMoveMinimallyAndUnownedTimeIsBounded() throws Throwable {
        try (NodeProcesses nodes = new NodeProcesses(dir, 3, 10_000);
                DsocClient admin = launch(nodes)) {
            final List<ShardWorker> all = new ArrayList<>();
            try {
                admin.createShardMap(MAP, SHARDS, MAX_MOVES);
                final List<ShardWorker> workers = new ArrayList<>();
                for (int i = 0; i < 4; i++) {
                    workers.add(worker(nodes, "worker-" + i));
                }
                all.addAll(workers);
                await("four workers settle", () -> settled(admin, workers));

                // 1. A worker crashes: it neither leaves nor acknowledges anything.
                final ShardMapView before = admin.getShardMap(MAP);
                final ShardWorker victim = workers.remove(3);
                final long crashed = System.nanoTime();
                victim.crash();
                await("the survivors settle", () -> settled(admin, workers));
                final ShardMapView after = admin.getShardMap(MAP);

                int moved = 0;
                for (int s = 0; s < SHARDS; s++) {
                    final ShardMapView.Assignment was = before.shards().get(s);
                    final ShardMapView.Assignment now = after.shards().get(s);
                    if (was.owner().equals(victim.member())) {
                        moved++;
                    } else {
                        assertEquals(was, now, "shard " + s + " was not the crashed worker's and must not move");
                    }
                }
                final long victimShards = before.shards().stream().filter(s -> s.owner().equals(victim.member())).count();
                assertEquals(victimShards, moved, "moved exactly the crashed worker's shards");

                final List<Long> unowned = new ArrayList<>();
                for (final ShardWorker worker : workers) {
                    for (final ShardWorker.Ownership o : worker.history()) {
                        if (o.startNanos() - crashed > 0) {
                            unowned.add(TimeUnit.NANOSECONDS.toMillis(o.startNanos() - crashed));
                        }
                    }
                }
                assertEquals(moved, unowned.size(), "every moved shard got a new owner");
                unowned.sort(null);
                final long bound = MEMBERSHIP.toMillis() + MEMBERSHIP.toMillis() / 3 + 1_500;
                System.err.printf("sharding: crash moved %d of %d shards (minimum %d); unowned ms: min %d, median %d, max %d (bound %d)%n",
                        moved, SHARDS, victimShards, unowned.get(0), unowned.get(unowned.size() / 2),
                        unowned.get(unowned.size() - 1), bound);
                assertTrue(unowned.get(unowned.size() - 1) <= bound, "unowned for at most " + bound + " ms: " + unowned);

                // 2. A worker joins: it takes its shards through handoffs, at most MAX_MOVES at a time.
                final ShardMapView beforeJoin = admin.getShardMap(MAP);
                final ShardWorker newcomer = worker(nodes, "worker-new");
                workers.add(newcomer);
                all.add(newcomer);
                int maxHandingOff = 0;
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
                while (!settled(admin, workers) && System.nanoTime() < deadline) {
                    final long handingOff = admin.getShardMap(MAP).shards().stream()
                            .filter(s -> s.state() == ShardMapView.State.HANDING_OFF).count();
                    maxHandingOff = Math.max(maxHandingOff, (int) handingOff);
                    Thread.sleep(20);
                }
                assertTrue(settled(admin, workers), "settled after the join");
                assertTrue(maxHandingOff <= MAX_MOVES, "at most " + MAX_MOVES + " handoffs at once, saw " + maxHandingOff);
                final ShardMapView afterJoin = admin.getShardMap(MAP);
                int joinMoved = 0;
                for (int s = 0; s < SHARDS; s++) {
                    if (!beforeJoin.shards().get(s).owner().equals(afterJoin.shards().get(s).owner())) {
                        assertEquals("worker-new", afterJoin.shards().get(s).owner(), "shards move only to the newcomer");
                        joinMoved++;
                    }
                }

                final Map<Integer, List<Long>> gaps = checkNoOverlapAndMeasureGaps(all);
                final long maxGap = gaps.values().stream().flatMap(List::stream).mapToLong(Long::longValue).max().orElse(0);
                System.err.printf("sharding: join moved %d shards, at most %d handing off at once; no overlapping ownership; max gap %d ms%n",
                        joinMoved, maxHandingOff, maxGap);
            } catch (Throwable t) {
                nodes.dumpLogs(System.err);
                throw t;
            } finally {
                for (final ShardWorker worker : all) {
                    worker.close();
                }
            }
        }
    }

    @Test
    void clusterStatusReportsLeaderAndContactTimes() throws Throwable {
        try (NodeProcesses nodes = new NodeProcesses(dir, 3, 10_000);
                DsocClient admin = launch(nodes)) {
            admin.write("k", "v");
            final long leader = admin.connectedNode();
            final ClusterStatusView status = admin.clusterStatus();
            assertEquals(leader, status.nodeId());
            assertEquals("LEADER", status.role());
            assertEquals(leader, status.leaderId());
            assertEquals(2, status.lastContactMs().size(), "the leader reports both followers");
        }
    }

    private DsocClient launch(NodeProcesses nodes) throws IOException, InterruptedException, Exception {
        nodes.startAll(true);
        for (long id = 1; id <= 3; id++) {
            nodes.awaitRunning(id, 60);
        }
        return client(nodes);
    }
}
