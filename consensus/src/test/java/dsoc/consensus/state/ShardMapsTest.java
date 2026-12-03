package dsoc.consensus.state;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.MessageLite;
import dsoc.protocol.statemachine.v1.AcknowledgeHandoff;
import dsoc.protocol.statemachine.v1.Command;
import dsoc.protocol.statemachine.v1.CommandResult;
import dsoc.protocol.statemachine.v1.CreateShardMap;
import dsoc.protocol.statemachine.v1.ExpireHandoff;
import dsoc.protocol.statemachine.v1.ExpireMember;
import dsoc.protocol.statemachine.v1.JoinShardMap;
import dsoc.protocol.statemachine.v1.LeaveShardMap;
import dsoc.protocol.statemachine.v1.MemberLease;
import dsoc.protocol.statemachine.v1.Rejection;
import dsoc.protocol.statemachine.v1.RenewMembership;
import dsoc.protocol.statemachine.v1.ShardAssignment;
import dsoc.protocol.statemachine.v1.ShardAssignment.State;
import dsoc.protocol.statemachine.v1.ShardMapState;
import dsoc.protocol.statemachine.v1.StateSnapshot;
import dsoc.sharding.Rendezvous;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

/** Shard maps and the deterministic rebalancer (ROADMAP M8). */
class ShardMapsTest {

    private final CoordinationState state = new CoordinationState();
    private long index;

    private CommandResult apply(Command.Builder command) {
        return state.apply(++index, ByteBuffer.wrap(command.build().toByteArray()));
    }

    private ShardMapState create(String name, int shards, int maxMoves) {
        final CommandResult result = apply(Command.newBuilder().setCreateShardMap(
                CreateShardMap.newBuilder().setName(name).setShardCount(shards).setMaxConcurrentMoves(maxMoves)));
        assertTrue(result.hasShardMap(), result::toString);
        return result.getShardMap();
    }

    private MemberLease join(String map, String member) {
        final CommandResult result = apply(Command.newBuilder().setJoinShardMap(
                JoinShardMap.newBuilder().setMap(map).setMember(member).setDurationMs(10_000)));
        assertTrue(result.hasMembership(), result::toString);
        return result.getMembership().getMember();
    }

    private boolean expire(String map, MemberLease member) {
        return apply(Command.newBuilder().setExpireMember(ExpireMember.newBuilder()
                .setMap(map).setMember(member.getMember()).setToken(member.getToken()).setRenewedAt(member.getRenewedAt())))
                .getShardMapChanged().getApplied();
    }

    private boolean acknowledge(String map, ShardAssignment shard) {
        return apply(Command.newBuilder().setAcknowledgeHandoff(
                AcknowledgeHandoff.newBuilder().setMap(map).setShard(shard.getShard()).setToken(shard.getToken())))
                .getShardMapChanged().getApplied();
    }

    private ShardMapState map(String name) {
        return state.shardMap(name).orElseThrow();
    }

    private static List<ShardAssignment> inState(ShardMapState map, State state) {
        return map.getShardsList().stream().filter(s -> s.getState() == state).toList();
    }

    /** Acknowledges every handoff until none is left, as cooperative owners would. */
    private void drain(String map) {
        for (int rounds = 0; rounds < 10_000; rounds++) {
            final List<ShardAssignment> handingOff = inState(map(map), State.HANDING_OFF);
            if (handingOff.isEmpty()) {
                return;
            }
            assertTrue(acknowledge(map, handingOff.get(0)));
        }
        throw new AssertionError("handoffs never finished");
    }

    private static void assertBalanced(ShardMapState map) {
        final List<String> members = map.getMembersList().stream().map(MemberLease::getMember).toList();
        for (final ShardAssignment shard : map.getShardsList()) {
            assertEquals(State.OWNED, shard.getState());
            assertEquals(Rendezvous.owner(map.getName(), shard.getShard(), members).orElseThrow(), shard.getOwner());
        }
    }

    @Test
    void createIsValidatedAndIdempotent() {
        final ShardMapState map = create("m", 64, 0);
        assertEquals(8, map.getMaxConcurrentMoves(), "the default is a shard count / 8");
        assertEquals(64, map.getShardsCount());
        assertTrue(inState(map, State.UNASSIGNED).size() == 64);
        assertEquals(map, create("m", 64, 0));
        assertEquals(Rejection.Code.SHARD_MAP_EXISTS, apply(Command.newBuilder().setCreateShardMap(
                CreateShardMap.newBuilder().setName("m").setShardCount(32))).getRejection().getCode());
        assertEquals(Rejection.Code.INVALID_ARGUMENT, apply(Command.newBuilder().setCreateShardMap(
                CreateShardMap.newBuilder().setName("x").setShardCount(0))).getRejection().getCode());
        assertEquals(Rejection.Code.INVALID_ARGUMENT, apply(Command.newBuilder().setCreateShardMap(
                CreateShardMap.newBuilder().setName("x").setShardCount(4).setMaxConcurrentMoves(5))).getRejection().getCode());
        assertEquals(Rejection.Code.UNKNOWN_SHARD_MAP, apply(Command.newBuilder().setJoinShardMap(
                JoinShardMap.newBuilder().setMap("nope").setMember("a").setDurationMs(10_000))).getRejection().getCode());
    }

    @Test
    void theFirstMemberGetsEveryShardWithTheJoinIndexAsToken() {
        create("m", 16, 16);
        final MemberLease a = join("m", "a");
        for (final ShardAssignment shard : map("m").getShardsList()) {
            assertEquals(State.OWNED, shard.getState());
            assertEquals("a", shard.getOwner());
            assertEquals(a.getToken(), shard.getToken());
        }
    }

    @Test
    void aNewMemberTakesItsShardsThroughHandoffs() {
        create("m", 64, 64);
        join("m", "a");
        join("m", "b");

        final List<ShardAssignment> handingOff = inState(map("m"), State.HANDING_OFF);
        assertFalse(handingOff.isEmpty());
        for (final ShardAssignment shard : handingOff) {
            assertEquals("a", shard.getOwner(), "the old owner keeps the shard until it lets go");
            assertEquals("b", shard.getTarget());
        }
        final ShardAssignment first = handingOff.get(0);
        assertTrue(acknowledge("m", first));
        final ShardAssignment moved = map("m").getShards(first.getShard());
        assertEquals("b", moved.getOwner());
        assertEquals(index, moved.getToken(), "the new grant's token is the acknowledgement's index");
        assertTrue(moved.getToken() > first.getToken());
        assertFalse(acknowledge("m", first), "a repeated acknowledgement changes nothing");

        drain("m");
        assertBalanced(map("m"));
    }

    @Test
    void handoffsAreRateLimited() {
        create("m", 64, 2);
        join("m", "a");
        join("m", "b");
        assertEquals(2, inState(map("m"), State.HANDING_OFF).size());

        acknowledge("m", inState(map("m"), State.HANDING_OFF).get(0));
        assertEquals(2, inState(map("m"), State.HANDING_OFF).size(), "the next move starts when one finishes");
        drain("m");
        assertBalanced(map("m"));
    }

    @Test
    void whenAMemberExpiresOnlyItsShardsMoveAndTheyMoveAtOnce() {
        create("m", 256, 256);
        join("m", "a");
        join("m", "b");
        final MemberLease c = join("m", "c");
        drain("m");
        final ShardMapState before = map("m");

        assertTrue(expire("m", c));
        final ShardMapState after = map("m");

        assertTrue(inState(after, State.HANDING_OFF).isEmpty(), "a dead member's shards are not handed off");
        int moved = 0;
        for (int s = 0; s < 256; s++) {
            final ShardAssignment was = before.getShards(s);
            final ShardAssignment now = after.getShards(s);
            if (was.getOwner().equals("c")) {
                assertTrue(now.getOwner().equals("a") || now.getOwner().equals("b"));
                assertEquals(index, now.getToken());
                moved++;
            } else {
                assertEquals(was, now, "shard " + s + " was not c's and must not change");
            }
        }
        assertEquals(inState(before, State.OWNED).stream().filter(s -> s.getOwner().equals("c")).count(), moved);
        assertEquals(moved, after.getMoves() - before.getMoves());
        assertBalanced(after);
    }

    @Test
    void staleExpiriesAndRenewalsChangeNothing() {
        create("m", 8, 8);
        final MemberLease a = join("m", "a");
        final CommandResult renewed = apply(Command.newBuilder().setRenewMembership(
                RenewMembership.newBuilder().setMap("m").setMember("a").setToken(a.getToken())));
        assertEquals(8, renewed.getMembership().getShardsCount(), "a renewal returns the member's shards");
        assertFalse(expire("m", a), "renewed since the timer started");
        assertEquals(Rejection.Code.LEASE_NOT_HELD, apply(Command.newBuilder().setRenewMembership(
                RenewMembership.newBuilder().setMap("m").setMember("a").setToken(a.getToken() + 1))).getRejection().getCode());
        assertEquals(Rejection.Code.LEASE_HELD, apply(Command.newBuilder().setJoinShardMap(
                JoinShardMap.newBuilder().setMap("m").setMember("a").setDurationMs(10_000))).getRejection().getCode());
        assertEquals(1, map("m").getMembersCount());
    }

    @Test
    void aHandoffIsCancelledWhenTheOwnerIsTheTargetAgain() {
        create("m", 64, 64);
        join("m", "a");
        final MemberLease b = join("m", "b");
        final ShardAssignment handingOff = inState(map("m"), State.HANDING_OFF).get(0);

        assertTrue(apply(Command.newBuilder().setLeaveShardMap(
                LeaveShardMap.newBuilder().setMap("m").setMember("b").setToken(b.getToken()))).getShardMapChanged().getApplied());
        final ShardAssignment back = map("m").getShards(handingOff.getShard());
        assertEquals(State.OWNED, back.getState());
        assertEquals("a", back.getOwner());
        assertEquals(handingOff.getToken(), back.getToken(), "the owner never let go, so it keeps its token");
    }

    @Test
    void anUnacknowledgedHandoffIsExpiredOnlyByAMatchingTimer() {
        create("m", 64, 64);
        join("m", "a");
        join("m", "b");
        final ShardAssignment shard = inState(map("m"), State.HANDING_OFF).get(0);
        final ExpireHandoff.Builder expire = ExpireHandoff.newBuilder()
                .setMap("m").setShard(shard.getShard()).setToken(shard.getToken());

        assertFalse(apply(Command.newBuilder().setExpireHandoff(expire.clone().setSince(shard.getSince() - 1)))
                .getShardMapChanged().getApplied());
        assertTrue(apply(Command.newBuilder().setExpireHandoff(expire.setSince(shard.getSince())))
                .getShardMapChanged().getApplied());
        assertEquals("b", map("m").getShards(shard.getShard()).getOwner());
    }

    @Test
    void shardMapsAreInSnapshotsAndValidatedOnLoad() throws Exception {
        create("m", 32, 4);
        join("m", "a");
        join("m", "b");
        final StateSnapshot snapshot = state.toSnapshot();
        final CoordinationState restored = CoordinationState.fromSnapshot(StateSnapshot.parseFrom(snapshot.toByteArray()));
        assertEquals(state.shardMaps(), restored.shardMaps());
        assertEquals(1, restored.digest().getShardMapCount());

        final ShardMapState good = snapshot.getShardMaps(0);
        final ShardAssignment owned = inState(good, State.OWNED).get(0);
        for (final ShardMapState bad : List.of(
                good.toBuilder().removeShards(0).build(),
                good.toBuilder().setShards(owned.getShard(), owned.toBuilder().setOwner("ghost")).build(),
                good.toBuilder().setShards(owned.getShard(), owned.toBuilder().setToken(10_000)).build(),
                good.toBuilder().setMaxConcurrentMoves(0).build())) {
            assertThrows(IllegalArgumentException.class,
                    () -> CoordinationState.fromSnapshot(snapshot.toBuilder().setShardMaps(0, bad).build()));
        }
    }

    /**
     * Random membership changes, renewals, acknowledgements and timer expiries, stale or not,
     * checked after every command: owners are members, handoffs stay within the limit, a shard's
     * token changes only when its owner changes, and is then the command's index. Replays are
     * identical, snapshots round-trip, and after draining every shard sits with its rendezvous
     * owner.
     */
    @Test
    void randomHistoriesKeepTheInvariants() throws Exception {
        for (int seed = 0; seed < 200; seed++) {
            final SplittableRandom random = new SplittableRandom(seed);
            final CoordinationState replay = new CoordinationState();
            final List<byte[]> log = new ArrayList<>();
            final int shards = 1 + random.nextInt(48);
            final int maxMoves = 1 + random.nextInt(shards);
            log.add(bytes(Command.newBuilder().setCreateShardMap(
                    CreateShardMap.newBuilder().setName("m").setShardCount(shards).setMaxConcurrentMoves(maxMoves))));
            final CoordinationState s = new CoordinationState();
            s.apply(1, ByteBuffer.wrap(log.get(0)));
            final Map<Integer, ShardAssignment> previous = new HashMap<>();
            for (int i = 2; i < 200; i++) {
                final ShardMapState map = s.shardMap("m").orElseThrow();
                final byte[] command = bytes(randomCommand(random, map));
                log.add(command);
                s.apply(i, ByteBuffer.wrap(command));
                final ShardMapState after = s.shardMap("m").orElseThrow();
                checkInvariants(after, maxMoves, previous, i, "seed " + seed + " step " + i);
            }
            for (int i = 0; i < log.size(); i++) {
                replay.apply(i + 1, ByteBuffer.wrap(log.get(i)));
            }
            assertArrayEquals(s.toSnapshot().toByteArray(), replay.toSnapshot().toByteArray(), "seed " + seed);
            final CoordinationState restored = CoordinationState.fromSnapshot(StateSnapshot.parseFrom(s.toSnapshot().toByteArray()));
            assertEquals(s.digest(), restored.digest(), "seed " + seed);

            // Cooperative owners acknowledge every handoff: the map converges to the rendezvous placement.
            long i = log.size();
            for (int rounds = 0; rounds < 10_000; rounds++) {
                final List<ShardAssignment> handingOff = inState(s.shardMap("m").orElseThrow(), State.HANDING_OFF);
                if (handingOff.isEmpty()) {
                    break;
                }
                s.apply(++i, ByteBuffer.wrap(bytes(Command.newBuilder().setAcknowledgeHandoff(AcknowledgeHandoff.newBuilder()
                        .setMap("m").setShard(handingOff.get(0).getShard()).setToken(handingOff.get(0).getToken())))));
            }
            final ShardMapState settled = s.shardMap("m").orElseThrow();
            if (settled.getMembersCount() > 0) {
                assertBalanced(settled);
            } else {
                assertEquals(shards, inState(settled, State.UNASSIGNED).size());
            }
        }
    }

    private static Command.Builder randomCommand(SplittableRandom random, ShardMapState map) {
        final String member = "w" + random.nextInt(6);
        final MemberLease current = map.getMembersList().stream()
                .filter(m -> m.getMember().equals(member)).findFirst().orElse(null);
        final long token = current == null || random.nextInt(5) == 0 ? 1 + random.nextInt(500) : current.getToken();
        final long renewedAt = current == null || random.nextInt(4) == 0 ? token : current.getRenewedAt();
        final ShardAssignment shard = map.getShards(random.nextInt(map.getShardCount()));
        final long shardToken = random.nextInt(5) == 0 ? shard.getToken() + 1 : shard.getToken();
        return switch (random.nextInt(7)) {
            case 0, 1 -> Command.newBuilder().setJoinShardMap(
                    JoinShardMap.newBuilder().setMap("m").setMember(member).setDurationMs(10_000));
            case 2 -> Command.newBuilder().setRenewMembership(
                    RenewMembership.newBuilder().setMap("m").setMember(member).setToken(token));
            case 3 -> Command.newBuilder().setLeaveShardMap(
                    LeaveShardMap.newBuilder().setMap("m").setMember(member).setToken(token));
            case 4 -> Command.newBuilder().setExpireMember(ExpireMember.newBuilder()
                    .setMap("m").setMember(member).setToken(token).setRenewedAt(renewedAt));
            case 5 -> Command.newBuilder().setAcknowledgeHandoff(
                    AcknowledgeHandoff.newBuilder().setMap("m").setShard(shard.getShard()).setToken(shardToken));
            default -> Command.newBuilder().setExpireHandoff(ExpireHandoff.newBuilder()
                    .setMap("m").setShard(shard.getShard()).setToken(shardToken).setSince(shard.getSince()));
        };
    }

    private static void checkInvariants(
            ShardMapState map, int maxMoves, Map<Integer, ShardAssignment> previous, long index, String where) {
        final List<String> members = map.getMembersList().stream().map(MemberLease::getMember).toList();
        int handingOff = 0;
        for (final ShardAssignment shard : map.getShardsList()) {
            switch (shard.getState()) {
                case UNASSIGNED -> assertTrue(members.isEmpty(), where + ": unassigned shard with members");
                case OWNED -> assertTrue(members.contains(shard.getOwner()), where + ": owner is not a member");
                case HANDING_OFF -> {
                    handingOff++;
                    assertTrue(members.contains(shard.getOwner()), where + ": owner is not a member");
                    assertTrue(members.contains(shard.getTarget()), where + ": target is not a member");
                    assertFalse(shard.getOwner().equals(shard.getTarget()), where);
                }
                case UNRECOGNIZED -> throw new AssertionError(where);
            }
            final ShardAssignment was = previous.put(shard.getShard(), shard);
            if (was != null && was.getState() != State.UNASSIGNED && shard.getState() != State.UNASSIGNED) {
                if (shard.getToken() != was.getToken()) {
                    assertFalse(shard.getOwner().equals(was.getOwner()), where + ": new token without a new owner");
                    assertEquals(index, shard.getToken(), where + ": a grant's token is its index");
                } else {
                    assertEquals(was.getOwner(), shard.getOwner(), where + ": new owner without a new token");
                }
            }
        }
        assertTrue(handingOff <= maxMoves, where + ": " + handingOff + " handoffs, limit " + maxMoves);
    }

    private static byte[] bytes(Command.Builder command) {
        final MessageLite message = command.build();
        return message.toByteArray();
    }
}
