package dsoc.chaos.nemesis;

import dsoc.chaos.cluster.DockerCluster;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * Injects a random schedule of faults into a {@link DockerCluster}: process crashes, process pauses
 * (standing in for long GC pauses), network partitions, and network delay with packet loss. By
 * default at most one node is crashed, paused or isolated at a time, so a majority is always able to
 * make progress. In aggressive mode (ROADMAP M9) the schedule also loses a majority at once and
 * overlaps two faults on different nodes; the cluster may then be unavailable for a while, and must
 * stay safe. Each fault is healed before the next starts.
 *
 * <p>Runs on the calling thread. Not thread-safe.
 */
public final class Nemesis {

    /** The faults the schedule chooses from. */
    public enum Fault {
        KILL_NODE,
        KILL_LEADER,
        PAUSE_NODE,
        PAUSE_LEADER,
        ISOLATE_NODE,
        ISOLATE_LEADER,
        SLOW_NETWORK,
        /** Aggressive only: a majority of nodes killed at once. */
        MAJORITY_DOWN,
        /** Aggressive only: two node faults (kill, pause or isolate) at once, on different nodes. */
        OVERLAPPING,
        /** Aggressive only: the leader cut off from clients, but not from its peers. */
        CLIENTS_CUT_FROM_LEADER
    }

    /** A fault as applied, for the test report. */
    public record Event(long startNanos, long endNanos, Fault fault, long node, String detail) {
        @Override
        public String toString() {
            return String.format("%-14s node %d for %4d ms %s", fault, node,
                    TimeUnit.NANOSECONDS.toMillis(endNanos - startNanos), detail);
        }
    }

    private final DockerCluster cluster;
    private final SplittableRandom random;
    private final boolean aggressive;
    private final List<Event> events = new ArrayList<>();

    public Nemesis(DockerCluster cluster, long seed) {
        this(cluster, seed, false);
    }

    /** @param aggressive also lose a majority and overlap faults */
    public Nemesis(DockerCluster cluster, long seed, boolean aggressive) {
        this.cluster = cluster;
        this.aggressive = aggressive;
        this.random = new SplittableRandom(seed);
    }

    public List<Event> events() {
        return List.copyOf(events);
    }

    /** Applies random faults until {@code durationMillis} have passed, then heals everything. */
    public void run(long durationMillis) throws IOException, InterruptedException {
        final long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(durationMillis);
        final List<Fault> faults = aggressive
                ? List.of(Fault.values())
                : List.of(Fault.values()).stream()
                        .filter(f -> f != Fault.MAJORITY_DOWN && f != Fault.OVERLAPPING && f != Fault.CLIENTS_CUT_FROM_LEADER)
                        .toList();
        while (System.nanoTime() < end) {
            Thread.sleep(500 + random.nextInt(2000)); // Healthy interval.
            final Fault fault = faults.get(random.nextInt(faults.size()));
            apply(fault, 1000 + random.nextInt(4000));
        }
        cluster.heal();
    }

    private void apply(Fault fault, long millis) throws IOException, InterruptedException {
        final long node = switch (fault) {
            case KILL_LEADER, PAUSE_LEADER, ISOLATE_LEADER, CLIENTS_CUT_FROM_LEADER -> leaderOrRandom();
            default -> 1L + random.nextInt(cluster.size());
        };
        final long start = System.nanoTime();
        String detail = "";
        switch (fault) {
            case KILL_NODE, KILL_LEADER -> {
                cluster.kill(node);
                Thread.sleep(millis);
                cluster.start(node, false);
            }
            case PAUSE_NODE, PAUSE_LEADER -> {
                cluster.pause(node);
                Thread.sleep(millis);
                cluster.resume(node);
            }
            case ISOLATE_NODE, ISOLATE_LEADER -> {
                cluster.partition(Set.of(node));
                Thread.sleep(millis);
                cluster.heal();
            }
            case CLIENTS_CUT_FROM_LEADER -> {
                cluster.isolateFromClients(node);
                Thread.sleep(millis);
                cluster.heal();
            }
            case MAJORITY_DOWN -> {
                final List<Long> victims = distinctNodes(cluster.size() / 2 + 1);
                detail = "(nodes " + victims + ")";
                for (final long victim : victims) {
                    cluster.kill(victim);
                }
                Thread.sleep(millis);
                for (final long victim : victims) {
                    cluster.start(victim, false);
                }
            }
            case OVERLAPPING -> {
                final List<Long> victims = distinctNodes(2);
                final Fault first = NODE_FAULTS.get(random.nextInt(NODE_FAULTS.size()));
                final Fault second = NODE_FAULTS.get(random.nextInt(NODE_FAULTS.size()));
                detail = "(" + first + " on " + victims.get(0) + ", " + second + " on " + victims.get(1) + ")";
                begin(first, victims.get(0));
                Thread.sleep(random.nextInt(1_000));
                begin(second, victims.get(1));
                Thread.sleep(millis);
                end(first, victims.get(0));
                end(second, victims.get(1));
            }
            case SLOW_NETWORK -> {
                final int delay = 20 + random.nextInt(100);
                final int loss = random.nextInt(10);
                detail = "(delay " + delay + " ms, jitter " + delay / 2 + " ms, loss " + loss + "%)";
                cluster.degradeNetwork(delay, delay / 2, loss);
                Thread.sleep(millis);
                cluster.heal();
            }
        }
        events.add(new Event(start, System.nanoTime(), fault, node, detail));
    }

    private static final List<Fault> NODE_FAULTS = List.of(Fault.KILL_NODE, Fault.PAUSE_NODE, Fault.ISOLATE_NODE);

    private void begin(Fault fault, long node) throws IOException, InterruptedException {
        switch (fault) {
            case KILL_NODE -> cluster.kill(node);
            case PAUSE_NODE -> cluster.pause(node);
            case ISOLATE_NODE -> cluster.partition(Set.of(node));
            default -> throw new IllegalArgumentException(fault.toString());
        }
    }

    private void end(Fault fault, long node) throws IOException {
        switch (fault) {
            case KILL_NODE -> cluster.start(node, false);
            case PAUSE_NODE -> cluster.resume(node);
            case ISOLATE_NODE -> cluster.heal();
            default -> throw new IllegalArgumentException(fault.toString());
        }
    }

    /** {@code count} different random nodes. */
    private List<Long> distinctNodes(int count) {
        final List<Long> nodes = new ArrayList<>(cluster.nodeIds());
        final List<Long> chosen = new ArrayList<>();
        for (int i = 0; i < count && !nodes.isEmpty(); i++) {
            chosen.add(nodes.remove(random.nextInt(nodes.size())));
        }
        return chosen;
    }

    private long leaderOrRandom() {
        final Optional<Long> leader = cluster.leader();
        return leader.orElseGet(() -> 1L + random.nextInt(cluster.size()));
    }
}
