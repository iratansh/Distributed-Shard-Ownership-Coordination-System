package dsoc.client;

import java.util.Map;

/**
 * One node's view of the cluster (not linearizable; for operators).
 *
 * @param nodeId the node that answered
 * @param role its Raft role
 * @param term its current term
 * @param leaderId the leader it knows of, or 0
 * @param appliedIndex the last log index it applied
 * @param lastContactMs per peer, milliseconds since it last heard from it (each follower, on the
 *     leader; the leader, on a follower): failure suspicion, not failure
 */
public record ClusterStatusView(long nodeId, String role, long term, long leaderId, long appliedIndex, Map<Long, Long> lastContactMs) {}
