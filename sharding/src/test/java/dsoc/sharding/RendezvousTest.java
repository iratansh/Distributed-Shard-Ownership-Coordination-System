package dsoc.sharding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

class RendezvousTest {

    private static final int SHARDS = 1024;

    private static Map<Integer, String> place(String map, List<String> members) {
        final Map<Integer, String> placement = new HashMap<>();
        for (int s = 0; s < SHARDS; s++) {
            placement.put(s, Rendezvous.owner(map, s, members).orElseThrow());
        }
        return placement;
    }

    private static List<String> members(int n) {
        final List<String> members = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            members.add("worker-" + i);
        }
        return members;
    }

    @Test
    void theHashIsFixed() {
        // Placement is part of the replicated state's behaviour: these values must never change.
        // They were computed by an independent implementation (Python) of the same definition.
        assertEquals(0x41c5b2d923ec09afL, ShardHash.of("orders", "7", "worker-1"));
        assertEquals(374, ShardHash.shardOf("customer-42", 1024));
        assertEquals(Optional.empty(), Rendezvous.owner("m", 0, List.of()));
    }

    @Test
    void placementDoesNotDependOnMemberOrder() {
        final List<String> members = members(7);
        final List<String> reversed = new ArrayList<>(members.reversed());
        for (int s = 0; s < SHARDS; s++) {
            assertEquals(Rendezvous.owner("m", s, members), Rendezvous.owner("m", s, reversed));
        }
    }

    @Test
    void shardsAreSpreadEvenly() {
        final Map<String, Integer> counts = new HashMap<>();
        place("m", members(8)).values().forEach(owner -> counts.merge(owner, 1, Integer::sum));
        for (final int count : counts.values()) {
            assertTrue(count > SHARDS / 8 * 0.7 && count < SHARDS / 8 * 1.3, counts.toString());
        }
    }

    @Test
    void whenAMemberLeavesOnlyItsShardsMove() {
        final SplittableRandom random = new SplittableRandom(1);
        for (int n = 2; n <= 12; n++) {
            final List<String> before = members(n);
            final List<String> after = new ArrayList<>(before);
            final String leaving = after.remove(random.nextInt(after.size()));
            final Map<Integer, String> was = place("m", before);
            final Map<Integer, String> now = place("m", after);
            for (int s = 0; s < SHARDS; s++) {
                if (!was.get(s).equals(leaving)) {
                    assertEquals(was.get(s), now.get(s), "shard " + s + " moved although its owner stayed");
                }
            }
        }
    }

    @Test
    void whenAMemberJoinsItTakesAboutItsShareAndNothingElseMoves() {
        for (int n = 1; n <= 12; n++) {
            final List<String> before = members(n);
            final List<String> after = new ArrayList<>(before);
            after.add("newcomer");
            final Map<Integer, String> was = place("m", before);
            final Map<Integer, String> now = place("m", after);
            int moved = 0;
            for (int s = 0; s < SHARDS; s++) {
                if (!was.get(s).equals(now.get(s))) {
                    assertEquals("newcomer", now.get(s), "a shard moved between two old members");
                    moved++;
                }
            }
            final double share = SHARDS / (n + 1.0);
            assertTrue(moved > share * 0.7 && moved < share * 1.3, n + " members: moved " + moved + ", share " + share);
        }
    }

    @Test
    void shardOfIsUniform() {
        final int[] counts = new int[16];
        for (int i = 0; i < 160_000; i++) {
            counts[ShardHash.shardOf("resource-" + i, 16)]++;
        }
        for (final int count : counts) {
            assertTrue(count > 9_000 && count < 11_000, Arrays.toString(counts));
        }
    }
}
