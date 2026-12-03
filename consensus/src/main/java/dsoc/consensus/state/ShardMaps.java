package dsoc.consensus.state;

import dsoc.protocol.statemachine.v1.AcknowledgeHandoff;
import dsoc.protocol.statemachine.v1.CommandResult;
import dsoc.protocol.statemachine.v1.CreateShardMap;
import dsoc.protocol.statemachine.v1.ExpireHandoff;
import dsoc.protocol.statemachine.v1.ExpireMember;
import dsoc.protocol.statemachine.v1.JoinShardMap;
import dsoc.protocol.statemachine.v1.LeaveShardMap;
import dsoc.protocol.statemachine.v1.MemberLease;
import dsoc.protocol.statemachine.v1.Membership;
import dsoc.protocol.statemachine.v1.Rejection;
import dsoc.protocol.statemachine.v1.RenewMembership;
import dsoc.protocol.statemachine.v1.ShardAssignment;
import dsoc.protocol.statemachine.v1.ShardMapChanged;
import dsoc.protocol.statemachine.v1.ShardMapState;
import dsoc.sharding.Rendezvous;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Shard maps (ROADMAP M8, ADR-0011): members, assignments and the deterministic rebalancer. Part
 * of {@link CoordinationState}: pure, no clocks.
 *
 * <p><b>Membership</b> is a lease per member (token = log index of the join), renewed as a
 * heartbeat and expired only by the leader's {@code ExpireMember}, exactly like resource leases.
 *
 * <p><b>Rebalancing</b> runs inside the state whenever membership changes or a handoff completes.
 * The target owner of each shard is its rendezvous-hashing owner among the current members.
 *
 * <ul>
 *   <li>An unassigned shard, or one whose owner is no longer a member, is granted to its target at
 *       once: a member that left or expired has stopped (or must have stopped) using its shards.
 *   <li>A shard owned by a live member that is not its target starts a handoff ({@code
 *       HANDING_OFF}), but only while fewer than {@code max_concurrent_moves} handoffs are in
 *       progress; the rest wait for a later rebalance. The owner stops using the shard and
 *       acknowledges, or the leader expires the handoff after the owner's membership duration.
 *       Then the shard is released and granted to its target.
 *   <li>A handoff whose owner becomes the target again is cancelled.
 * </ul>
 *
 * Every grant gets the grant's log index as its fencing token, so a shard's tokens increase.
 *
 * <p>Not thread-safe; owned by {@link CoordinationState}.
 */
final class ShardMaps {

    static final int MAX_SHARD_COUNT = 4096;
    static final int MAX_MAPS = 100;
    static final int MAX_MEMBERS = 1000;
    static final int MAX_NAME_BYTES = 256;

    /** One shard map. Shards are immutable protobuf values, replaced on change. */
    private static final class ShardMap {
        final String name;
        final int shardCount;
        final int maxMoves;
        final TreeMap<String, MemberLease> members = new TreeMap<>();
        final ShardAssignment[] shards;
        long moves;

        ShardMap(String name, int shardCount, int maxMoves) {
            this.name = name;
            this.shardCount = shardCount;
            this.maxMoves = maxMoves;
            this.shards = new ShardAssignment[shardCount];
        }

        ShardMapState toState() {
            return ShardMapState.newBuilder()
                    .setName(name)
                    .setShardCount(shardCount)
                    .setMaxConcurrentMoves(maxMoves)
                    .addAllMembers(members.values())
                    .addAllShards(List.of(shards))
                    .setMoves(moves)
                    .build();
        }
    }

    private final TreeMap<String, ShardMap> maps = new TreeMap<>();

    int count() {
        return maps.size();
    }

    Optional<ShardMapState> get(String name) {
        final ShardMap map = maps.get(name);
        return map == null ? Optional.empty() : Optional.of(map.toState());
    }

    List<ShardMapState> all() {
        return maps.values().stream().map(ShardMap::toState).toList();
    }

    // ---------------------------------------------------------------------------- commands

    CommandResult create(long index, CreateShardMap create) {
        final Rejection invalid = name("map name", create.getName());
        if (invalid != null) {
            return rejected(invalid);
        }
        if (create.getShardCount() < 1 || create.getShardCount() > MAX_SHARD_COUNT) {
            return rejected(Rejection.Code.INVALID_ARGUMENT, "shard count must be from 1 to " + MAX_SHARD_COUNT);
        }
        if (create.getMaxConcurrentMoves() > create.getShardCount()) {
            return rejected(Rejection.Code.INVALID_ARGUMENT, "max_concurrent_moves exceeds the shard count");
        }
        final int maxMoves = create.getMaxConcurrentMoves() == 0
                ? Math.max(1, create.getShardCount() / 8)
                : create.getMaxConcurrentMoves();
        final ShardMap existing = maps.get(create.getName());
        if (existing != null) {
            return existing.shardCount == create.getShardCount() && existing.maxMoves == maxMoves
                    ? CommandResult.newBuilder().setShardMap(existing.toState()).build()
                    : rejected(Rejection.Code.SHARD_MAP_EXISTS, "shard map " + create.getName()
                            + " exists with " + existing.shardCount + " shards and " + existing.maxMoves + " moves");
        }
        if (maps.size() >= MAX_MAPS) {
            return rejected(Rejection.Code.RESOURCE_EXHAUSTED, "too many shard maps");
        }
        final ShardMap map = new ShardMap(create.getName(), create.getShardCount(), maxMoves);
        for (int s = 0; s < map.shardCount; s++) {
            map.shards[s] = ShardAssignment.newBuilder().setShard(s).setSince(index).build();
        }
        maps.put(map.name, map);
        return CommandResult.newBuilder().setShardMap(map.toState()).build();
    }

    CommandResult join(long index, JoinShardMap join) {
        final ShardMap map = maps.get(join.getMap());
        if (map == null) {
            return unknownMap(join.getMap());
        }
        final Rejection invalid = name("member", join.getMember());
        if (invalid != null) {
            return rejected(invalid);
        }
        if (join.getDurationMs() < CoordinationState.MIN_LEASE_MS || join.getDurationMs() > CoordinationState.MAX_LEASE_MS) {
            return rejected(Rejection.Code.INVALID_ARGUMENT, "membership duration must be from "
                    + CoordinationState.MIN_LEASE_MS + " to " + CoordinationState.MAX_LEASE_MS + " ms");
        }
        final MemberLease current = map.members.get(join.getMember());
        if (current != null) {
            return CommandResult.newBuilder().setRejection(Rejection.newBuilder()
                    .setCode(Rejection.Code.LEASE_HELD)
                    .setMessage(join.getMember() + " is already a member")
                    .setCurrentRevision(current.getToken())).build();
        }
        if (map.members.size() >= MAX_MEMBERS) {
            return rejected(Rejection.Code.RESOURCE_EXHAUSTED, "too many members");
        }
        map.members.put(join.getMember(), MemberLease.newBuilder()
                .setMember(join.getMember())
                .setToken(index)
                .setDurationMs(join.getDurationMs())
                .setRenewedAt(index)
                .build());
        rebalance(map, index);
        return membership(map, join.getMember());
    }

    CommandResult renew(long index, RenewMembership renew) {
        final ShardMap map = maps.get(renew.getMap());
        if (map == null) {
            return unknownMap(renew.getMap());
        }
        final MemberLease current = map.members.get(renew.getMember());
        if (current == null || current.getToken() != renew.getToken()) {
            return CommandResult.newBuilder().setRejection(Rejection.newBuilder()
                    .setCode(Rejection.Code.LEASE_NOT_HELD)
                    .setMessage(renew.getMember() + " is not a member with token " + renew.getToken())
                    .setCurrentRevision(current == null ? 0 : current.getToken())).build();
        }
        map.members.put(current.getMember(), current.toBuilder().setRenewedAt(index).build());
        return membership(map, renew.getMember());
    }

    CommandResult leave(long index, LeaveShardMap leave) {
        final ShardMap map = maps.get(leave.getMap());
        if (map == null) {
            return unknownMap(leave.getMap());
        }
        final MemberLease current = map.members.get(leave.getMember());
        final boolean applied = current != null && current.getToken() == leave.getToken();
        if (applied) {
            map.members.remove(leave.getMember());
            rebalance(map, index);
        }
        return changed(map, applied);
    }

    CommandResult expireMember(long index, ExpireMember expire) {
        final ShardMap map = maps.get(expire.getMap());
        if (map == null) {
            return unknownMap(expire.getMap());
        }
        final MemberLease current = map.members.get(expire.getMember());
        final boolean applied = current != null
                && current.getToken() == expire.getToken()
                && current.getRenewedAt() == expire.getRenewedAt();
        if (applied) {
            map.members.remove(expire.getMember());
            rebalance(map, index);
        }
        return changed(map, applied);
    }

    CommandResult acknowledge(long index, AcknowledgeHandoff ack) {
        final ShardMap map = maps.get(ack.getMap());
        if (map == null) {
            return unknownMap(ack.getMap());
        }
        final ShardAssignment shard = shard(map, ack.getShard());
        final boolean applied = shard != null
                && shard.getState() == ShardAssignment.State.HANDING_OFF
                && shard.getToken() == ack.getToken();
        if (applied) {
            completeHandoff(map, shard.getShard(), index);
            rebalance(map, index);
        }
        return changed(map, applied);
    }

    CommandResult expireHandoff(long index, ExpireHandoff expire) {
        final ShardMap map = maps.get(expire.getMap());
        if (map == null) {
            return unknownMap(expire.getMap());
        }
        final ShardAssignment shard = shard(map, expire.getShard());
        final boolean applied = shard != null
                && shard.getState() == ShardAssignment.State.HANDING_OFF
                && shard.getToken() == expire.getToken()
                && shard.getSince() == expire.getSince();
        if (applied) {
            completeHandoff(map, shard.getShard(), index);
            rebalance(map, index);
        }
        return changed(map, applied);
    }

    // -------------------------------------------------------------------------- rebalancing

    /** Moves shards toward their rendezvous owners, within the concurrent-move limit. */
    private static void rebalance(ShardMap map, long index) {
        final List<String> members = List.copyOf(map.members.keySet());
        int handingOff = 0;
        for (final ShardAssignment shard : map.shards) {
            if (shard.getState() == ShardAssignment.State.HANDING_OFF) {
                handingOff++;
            }
        }
        for (int s = 0; s < map.shardCount; s++) {
            final ShardAssignment shard = map.shards[s];
            final Optional<String> target = Rendezvous.owner(map.name, s, members);
            if (target.isEmpty()) {
                if (shard.getState() != ShardAssignment.State.UNASSIGNED) {
                    map.shards[s] = ShardAssignment.newBuilder().setShard(s).setSince(index).build();
                }
                continue;
            }
            final boolean ownerIsMember = map.members.containsKey(shard.getOwner());
            switch (shard.getState()) {
                case UNASSIGNED -> map.shards[s] = granted(s, target.get(), index);
                case OWNED -> {
                    if (!ownerIsMember) {
                        map.shards[s] = granted(s, target.get(), index);
                        map.moves++;
                    } else if (!shard.getOwner().equals(target.get()) && handingOff < map.maxMoves) {
                        map.shards[s] = shard.toBuilder()
                                .setState(ShardAssignment.State.HANDING_OFF)
                                .setTarget(target.get())
                                .setSince(index)
                                .build();
                        handingOff++;
                    }
                }
                case HANDING_OFF -> {
                    if (!ownerIsMember) {
                        map.shards[s] = granted(s, target.get(), index);
                        map.moves++;
                        handingOff--;
                    } else if (shard.getOwner().equals(target.get())) {
                        // The owner is the target again: cancel; it keeps its token.
                        map.shards[s] = shard.toBuilder()
                                .setState(ShardAssignment.State.OWNED)
                                .clearTarget()
                                .setSince(index)
                                .build();
                        handingOff--;
                    } else if (!shard.getTarget().equals(target.get())) {
                        // A different successor; the old owner's obligation and deadline stay.
                        map.shards[s] = shard.toBuilder().setTarget(target.get()).build();
                    }
                }
                case UNRECOGNIZED -> throw new IllegalStateException("shard " + s + " has an unknown state");
            }
        }
    }

    /** Releases a handed-off shard and grants it to its current target. */
    private static void completeHandoff(ShardMap map, int s, long index) {
        final Optional<String> target = Rendezvous.owner(map.name, s, List.copyOf(map.members.keySet()));
        map.shards[s] = target.isEmpty()
                ? ShardAssignment.newBuilder().setShard(s).setSince(index).build()
                : granted(s, target.get(), index);
        map.moves++;
    }

    private static ShardAssignment granted(int shard, String owner, long index) {
        return ShardAssignment.newBuilder()
                .setShard(shard)
                .setState(ShardAssignment.State.OWNED)
                .setOwner(owner)
                .setToken(index)
                .setSince(index)
                .build();
    }

    // ---------------------------------------------------------------------------- snapshots

    /**
     * Restores shard maps from a snapshot, checking their invariants.
     *
     * @throws IllegalArgumentException if a map is inconsistent
     */
    void restore(List<ShardMapState> states, long lastCommandIndex) {
        String previous = null;
        for (final ShardMapState state : states) {
            if (previous != null && previous.compareTo(state.getName()) >= 0) {
                throw new IllegalArgumentException("snapshot shard maps are not strictly sorted at " + state.getName());
            }
            if (state.getShardCount() < 1 || state.getShardCount() > MAX_SHARD_COUNT
                    || state.getShardsCount() != state.getShardCount()
                    || state.getMaxConcurrentMoves() < 1 || state.getMaxConcurrentMoves() > state.getShardCount()) {
                throw new IllegalArgumentException("snapshot shard map " + state.getName() + " has inconsistent sizes");
            }
            final ShardMap map = new ShardMap(state.getName(), state.getShardCount(), state.getMaxConcurrentMoves());
            map.moves = state.getMoves();
            String previousMember = null;
            for (final MemberLease member : state.getMembersList()) {
                if ((previousMember != null && previousMember.compareTo(member.getMember()) >= 0)
                        || member.getToken() < 1 || member.getRenewedAt() < member.getToken()
                        || member.getRenewedAt() > lastCommandIndex) {
                    throw new IllegalArgumentException("snapshot shard map " + state.getName() + " has a bad member " + member.getMember());
                }
                map.members.put(member.getMember(), member);
                previousMember = member.getMember();
            }
            for (int s = 0; s < map.shardCount; s++) {
                final ShardAssignment shard = state.getShards(s);
                final boolean consistent = shard.getShard() == s && switch (shard.getState()) {
                    case UNASSIGNED -> map.members.isEmpty();
                    case OWNED -> map.members.containsKey(shard.getOwner()) && shard.getToken() <= lastCommandIndex;
                    case HANDING_OFF -> map.members.containsKey(shard.getOwner())
                            && map.members.containsKey(shard.getTarget()) && shard.getToken() <= lastCommandIndex;
                    case UNRECOGNIZED -> false;
                };
                if (!consistent) {
                    throw new IllegalArgumentException("snapshot shard map " + state.getName() + " has a bad shard " + s);
                }
                map.shards[s] = shard;
            }
            maps.put(map.name, map);
            previous = state.getName();
        }
    }

    // ------------------------------------------------------------------------------ helpers

    private static ShardAssignment shard(ShardMap map, int shard) {
        return shard >= 0 && shard < map.shardCount ? map.shards[shard] : null;
    }

    private static CommandResult membership(ShardMap map, String member) {
        final Membership.Builder membership = Membership.newBuilder()
                .setMap(map.name)
                .setShardCount(map.shardCount)
                .setMember(map.members.get(member));
        for (final ShardAssignment shard : map.shards) {
            if (shard.getState() != ShardAssignment.State.UNASSIGNED && shard.getOwner().equals(member)) {
                membership.addShards(shard);
            }
        }
        return CommandResult.newBuilder().setMembership(membership).build();
    }

    private static CommandResult changed(ShardMap map, boolean applied) {
        return CommandResult.newBuilder()
                .setShardMapChanged(ShardMapChanged.newBuilder().setMap(map.name).setApplied(applied))
                .build();
    }

    private static CommandResult unknownMap(String name) {
        return rejected(Rejection.Code.UNKNOWN_SHARD_MAP, "no shard map " + name);
    }

    private static Rejection name(String what, String name) {
        if (name.isEmpty()) {
            return Rejection.newBuilder().setCode(Rejection.Code.INVALID_ARGUMENT).setMessage(what + " must not be empty").build();
        }
        if (name.getBytes(StandardCharsets.UTF_8).length > MAX_NAME_BYTES) {
            return Rejection.newBuilder().setCode(Rejection.Code.INVALID_ARGUMENT)
                    .setMessage(what + " exceeds " + MAX_NAME_BYTES + " bytes").build();
        }
        return null;
    }

    private static CommandResult rejected(Rejection rejection) {
        return CommandResult.newBuilder().setRejection(rejection).build();
    }

    private static CommandResult rejected(Rejection.Code code, String message) {
        return rejected(Rejection.newBuilder().setCode(code).setMessage(message).build());
    }
}
