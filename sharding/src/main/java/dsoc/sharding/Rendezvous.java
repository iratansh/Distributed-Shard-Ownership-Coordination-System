package dsoc.sharding;

import java.util.Collection;
import java.util.Optional;

/**
 * Rendezvous (highest-random-weight) placement: a shard belongs to the member with the highest
 * {@code hash(map, shard, member)}.
 *
 * <p>Every node and client computes the same answer from the same member set, with no shared
 * ring or table. When a member leaves, only the shards it owned move (each to its runner-up); when
 * one joins, it takes over exactly the shards for which it now scores highest, about {@code 1/n}
 * of them. That is the minimum movement any placement can achieve. See ADR-0011.
 */
public final class Rendezvous {

    private Rendezvous() {}

    /** The owner of {@code shard} among {@code members}, or empty if there are none. */
    public static Optional<String> owner(String map, int shard, Collection<String> members) {
        String best = null;
        long bestScore = 0;
        final String shardName = Integer.toString(shard);
        for (final String member : members) {
            final long score = ShardHash.of(map, shardName, member);
            // Unsigned comparison; ties (astronomically unlikely) go to the smaller name.
            if (best == null || Long.compareUnsigned(score, bestScore) > 0
                    || (score == bestScore && member.compareTo(best) < 0)) {
                best = member;
                bestScore = score;
            }
        }
        return Optional.ofNullable(best);
    }
}
