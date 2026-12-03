package dsoc.client;

import java.util.List;

/**
 * A shard map as read with {@code GetShardMap} (linearizable).
 *
 * @param name the map
 * @param shardCount number of shards
 * @param maxConcurrentMoves handoffs allowed in progress at once
 * @param members current members, sorted
 * @param shards every shard's assignment, in shard order
 * @param moves completed ownership changes so far
 */
public record ShardMapView(
        String name, int shardCount, int maxConcurrentMoves, List<String> members, List<Assignment> shards, long moves) {

    /** One shard's state. {@code owner} and {@code target} are empty when not applicable. */
    public record Assignment(int shard, State state, String owner, long token, String target) {}

    public enum State {
        UNASSIGNED,
        OWNED,
        HANDING_OFF
    }
}
