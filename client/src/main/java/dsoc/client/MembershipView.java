package dsoc.client;

import java.util.List;

/**
 * A worker's membership in a shard map, as of a join or renewal (ROADMAP M8).
 *
 * @param map the shard map
 * @param member this worker
 * @param token the membership's token (log index of the join)
 * @param durationMs the membership duration
 * @param shardCount the map's shard count
 * @param validUntilNanos {@link System#nanoTime()} until which the listed ownership may be relied
 *     on: the request's send time plus the validity the cluster reported
 * @param shards the shards this member owns or must hand off
 */
public record MembershipView(
        String map, String member, long token, long durationMs, int shardCount, long validUntilNanos, List<Shard> shards) {

    /**
     * One of the member's shards.
     *
     * @param shard the shard number
     * @param token its fencing token
     * @param handingOff true if the member must stop using it and acknowledge
     */
    public record Shard(int shard, long token, boolean handingOff) {}
}
