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
 * (standing in for long GC pauses), network partitions, and network delay with packet loss. At most
 * one node is crashed, paused or isolated at a time, so a majority is always able to make progress.
 * Each fault is healed before the next starts.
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
        SLOW_NETWORK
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
    private final List<Event> events = new ArrayList<>();

    public Nemesis(DockerCluster cluster, long seed) {
        this.cluster = cluster;
        this.random = new SplittableRandom(seed);
    }

    public List<Event> events() {
        return List.copyOf(events);
    }

    /** Applies random faults until {@code durationMillis} have passed, then heals everything. */
    public void run(long durationMillis) throws IOException, InterruptedException {
        final long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(durationMillis);
        final List<Fault> faults = List.of(Fault.values());
        while (System.nanoTime() < end) {
            Thread.sleep(500 + random.nextInt(2000)); // Healthy interval.
            final Fault fault = faults.get(random.nextInt(faults.size()));
            apply(fault, 1000 + random.nextInt(4000));
        }
        cluster.heal();
    }

    private void apply(Fault fault, long millis) throws IOException, InterruptedException {
        final long node = switch (fault) {
            case KILL_LEADER, PAUSE_LEADER, ISOLATE_LEADER -> leaderOrRandom();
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

    private long leaderOrRandom() {
        final Optional<Long> leader = cluster.leader();
        return leader.orElseGet(() -> 1L + random.nextInt(cluster.size()));
    }
}
