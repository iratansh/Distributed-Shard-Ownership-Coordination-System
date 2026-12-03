package dsoc.consensus.state;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import dsoc.protocol.statemachine.v1.AcquireLease;
import dsoc.protocol.statemachine.v1.CloseSession;
import dsoc.protocol.statemachine.v1.Command;
import dsoc.protocol.statemachine.v1.CommandResult;
import dsoc.protocol.statemachine.v1.ExpireLease;
import dsoc.protocol.statemachine.v1.GetOwner;
import dsoc.protocol.statemachine.v1.KeepAlive;
import dsoc.protocol.statemachine.v1.Lease;
import dsoc.protocol.statemachine.v1.OpenSession;
import dsoc.protocol.statemachine.v1.Query;
import dsoc.protocol.statemachine.v1.QueryResult;
import dsoc.protocol.statemachine.v1.RegisterCompareAndSet;
import dsoc.protocol.statemachine.v1.RegisterEntry;
import dsoc.protocol.statemachine.v1.RegisterRead;
import dsoc.protocol.statemachine.v1.RegisterValue;
import dsoc.protocol.statemachine.v1.RegisterWrite;
import dsoc.protocol.statemachine.v1.Rejection;
import dsoc.protocol.statemachine.v1.ReleaseLease;
import dsoc.protocol.statemachine.v1.RenewLease;
import dsoc.protocol.statemachine.v1.SessionEntry;
import dsoc.protocol.statemachine.v1.SessionRef;
import dsoc.protocol.statemachine.v1.StateDigestRequest;
import dsoc.protocol.statemachine.v1.StateSnapshot;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

class CoordinationStateTest {

    // --- helpers -----------------------------------------------------------------------

    private static ByteBuffer write(String key, String value) {
        return encode(Command.newBuilder()
                .setRegisterWrite(RegisterWrite.newBuilder().setKey(key).setValue(ByteString.copyFromUtf8(value)))
                .build());
    }

    private static ByteBuffer cas(String key, long expected, String value) {
        return encode(Command.newBuilder()
                .setRegisterCompareAndSet(RegisterCompareAndSet.newBuilder()
                        .setKey(key)
                        .setExpectedRevision(expected)
                        .setValue(ByteString.copyFromUtf8(value)))
                .build());
    }

    private static ByteBuffer encode(com.google.protobuf.MessageLite message) {
        return ByteBuffer.wrap(message.toByteArray());
    }

    private static RegisterValue read(CoordinationState state, String key) {
        final QueryResult result = state.query(encode(Query.newBuilder()
                .setRegisterRead(RegisterRead.newBuilder().setKey(key))
                .build()));
        assertTrue(result.hasRegisterValue(), result::toString);
        return result.getRegisterValue();
    }

    private static Rejection.Code rejectionCode(CommandResult result) {
        assertTrue(result.hasRejection(), result::toString);
        return result.getRejection().getCode();
    }

    // --- semantics ---------------------------------------------------------------------

    @Test
    void writeSetsTheValueAndTheRevisionIsTheLogIndex() {
        final CoordinationState state = new CoordinationState();

        final CommandResult result = state.apply(7, write("a", "x"));

        assertEquals(7, result.getRegisterWritten().getRevision());
        assertEquals("x", read(state, "a").getValue().toStringUtf8());
        assertEquals(7, read(state, "a").getRevision());
        assertEquals(7, state.lastCommandIndex());
    }

    @Test
    void readingAMissingRegisterReportsNotFound() {
        final RegisterValue value = read(new CoordinationState(), "missing");

        assertFalse(value.getFound());
        assertEquals(0, value.getRevision());
    }

    @Test
    void compareAndSetChecksTheRevision() {
        final CoordinationState state = new CoordinationState();

        assertEquals(3, state.apply(3, cas("a", 0, "first")).getRegisterWritten().getRevision());

        final CommandResult stale = state.apply(4, cas("a", 0, "second"));
        assertEquals(Rejection.Code.REVISION_MISMATCH, rejectionCode(stale));
        assertEquals(3, stale.getRejection().getCurrentRevision());
        assertEquals("first", read(state, "a").getValue().toStringUtf8());

        assertEquals(5, state.apply(5, cas("a", 3, "third")).getRegisterWritten().getRevision());
        assertEquals("third", read(state, "a").getValue().toStringUtf8());
    }

    @Test
    void invalidArgumentsAreRejectedWithoutChangingRegisters() {
        final CoordinationState state = new CoordinationState();
        final String longKey = "é".repeat(CoordinationState.MAX_KEY_BYTES / 2 + 1); // 2 bytes per char in UTF-8
        final String bigValue = "v".repeat(CoordinationState.MAX_VALUE_BYTES + 1);

        assertEquals(Rejection.Code.INVALID_ARGUMENT, rejectionCode(state.apply(1, write("", "x"))));
        assertEquals(Rejection.Code.INVALID_ARGUMENT, rejectionCode(state.apply(2, write(longKey, "x"))));
        assertEquals(Rejection.Code.INVALID_ARGUMENT, rejectionCode(state.apply(3, cas("k", 0, bigValue))));

        assertEquals(0, state.registerCount());
        assertEquals(3, state.lastCommandIndex()); // Rejected commands still consume their log index.
    }

    @Test
    void malformedInputIsRejectedNotThrown() {
        final CoordinationState state = new CoordinationState();

        assertEquals(Rejection.Code.MALFORMED, rejectionCode(state.apply(1, ByteBuffer.wrap(new byte[] {(byte) 0xff, 1}))));
        assertEquals(Rejection.Code.MALFORMED, rejectionCode(state.apply(2, ByteBuffer.allocate(0)))); // no kind set
        final QueryResult query = state.query(ByteBuffer.wrap(new byte[] {(byte) 0xff}));
        assertEquals(Rejection.Code.MALFORMED, query.getRejection().getCode());
    }

    @Test
    void logIndexMustIncrease() {
        final CoordinationState state = new CoordinationState();
        state.apply(5, write("a", "x"));

        assertThrows(IllegalStateException.class, () -> state.apply(5, write("a", "y")));
        assertThrows(IllegalStateException.class, () -> state.apply(4, write("a", "y")));
        assertEquals("x", read(state, "a").getValue().toStringUtf8());
    }

    @Test
    void snapshotsListRegistersSortedByKey() {
        final CoordinationState state = new CoordinationState();
        state.apply(1, write("m", "1"));
        state.apply(2, write("b", "2"));
        state.apply(3, write("z", "3"));

        final List<String> keys = state.toSnapshot().getRegistersList().stream().map(RegisterEntry::getKey).toList();
        assertEquals(List.of("b", "m", "z"), keys);
        assertEquals(3, state.toSnapshot().getLastCommandIndex());
    }

    @Test
    void fromSnapshotRejectsInconsistentSnapshots() {
        final RegisterEntry a = RegisterEntry.newBuilder().setKey("a").setRevision(1).build();
        final RegisterEntry b = RegisterEntry.newBuilder().setKey("b").setRevision(2).build();

        assertThrows(IllegalArgumentException.class, () -> CoordinationState.fromSnapshot(
                StateSnapshot.newBuilder().setLastCommandIndex(5).addRegisters(b).addRegisters(a).build()));
        assertThrows(IllegalArgumentException.class, () -> CoordinationState.fromSnapshot(
                StateSnapshot.newBuilder().setLastCommandIndex(5).addRegisters(a).addRegisters(a).build()));
        assertThrows(IllegalArgumentException.class, () -> CoordinationState.fromSnapshot(
                StateSnapshot.newBuilder().setLastCommandIndex(1).addRegisters(b).build())); // revision > index
        assertThrows(IllegalArgumentException.class, () -> CoordinationState.fromSnapshot(
                StateSnapshot.newBuilder().setLastCommandIndex(5)
                        .addRegisters(RegisterEntry.newBuilder().setKey("c").setRevision(0)).build()));
    }

    @Test
    void digestQueryMatchesDigest() {
        final CoordinationState state = new CoordinationState();
        state.apply(1, write("a", "x"));

        final QueryResult result = state.query(encode(
                Query.newBuilder().setStateDigest(StateDigestRequest.getDefaultInstance()).build()));

        assertEquals(state.digest(), result.getStateDigest());
        assertEquals(1, result.getStateDigest().getRegisterCount());
        assertEquals(32, result.getStateDigest().getSha256().size());
    }

    // --- randomized determinism and snapshot equivalence -------------------------------

    // --- sessions ----------------------------------------------------------------------

    private static ByteBuffer inSession(Command.Builder command, long session, long sequence, long timeMs) {
        return encode(command
                .setSession(SessionRef.newBuilder().setSessionId(session).setSequence(sequence))
                .setSubmitTimeMs(timeMs)
                .build());
    }

    private static Command.Builder writeCommand(String key, String value) {
        return Command.newBuilder()
                .setRegisterWrite(RegisterWrite.newBuilder().setKey(key).setValue(ByteString.copyFromUtf8(value)));
    }

    private static long open(CoordinationState state, long index, long timeoutMs, long timeMs) {
        final CommandResult result = state.apply(index, encode(Command.newBuilder()
                .setOpenSession(OpenSession.newBuilder().setTimeoutMs(timeoutMs))
                .setSubmitTimeMs(timeMs)
                .build()));
        assertTrue(result.hasSessionOpened(), result::toString);
        assertEquals(index, result.getSessionOpened().getSessionId());
        return result.getSessionOpened().getSessionId();
    }

    @Test
    void aRetriedSequenceReturnsTheRecordedResultWithoutApplyingAgain() {
        final CoordinationState state = new CoordinationState();
        final long session = open(state, 1, 10_000, 1_000);

        final CommandResult first = state.apply(2, inSession(writeCommand("k", "a"), session, 1, 1_000));
        state.apply(3, write("k", "b")); // Someone else overwrites it.
        final CommandResult retry = state.apply(4, inSession(writeCommand("k", "a"), session, 1, 1_000));

        assertEquals(first, retry);
        assertEquals(2, retry.getRegisterWritten().getRevision());
        assertEquals("b", read(state, "k").getValue().toStringUtf8(), "the retry did not write again");
        assertEquals(3, read(state, "k").getRevision());
    }

    @Test
    void staleSequencesAreRejectedAndGapsAreAllowed() {
        final CoordinationState state = new CoordinationState();
        final long session = open(state, 1, 10_000, 1_000);

        state.apply(2, inSession(writeCommand("k", "a"), session, 1, 1_000));
        final CommandResult gap = state.apply(3, inSession(writeCommand("k", "c"), session, 3, 1_000));
        final CommandResult late = state.apply(4, inSession(writeCommand("k", "b"), session, 2, 1_000));

        assertEquals(3, gap.getRegisterWritten().getRevision());
        assertEquals(Rejection.Code.STALE_SEQUENCE, rejectionCode(late));
        assertEquals("c", read(state, "k").getValue().toStringUtf8(), "the late request did not take effect");
    }

    @Test
    void commandsOnUnknownSessionsAreRejectedAndNotApplied() {
        final CoordinationState state = new CoordinationState();

        assertEquals(Rejection.Code.UNKNOWN_SESSION, rejectionCode(state.apply(1, inSession(writeCommand("k", "a"), 99, 1, 0))));
        assertFalse(read(state, "k").getFound());
        assertEquals(Rejection.Code.INVALID_ARGUMENT, rejectionCode(state.apply(2, encode(
                Command.newBuilder().setKeepAlive(KeepAlive.getDefaultInstance()).build()))));
        final long session = open(state, 3, 10_000, 0);
        assertEquals(Rejection.Code.INVALID_ARGUMENT, rejectionCode(state.apply(4, inSession(writeCommand("k", "a"), session, 0, 0))));
        assertEquals(Rejection.Code.INVALID_ARGUMENT, rejectionCode(state.apply(5, encode(
                Command.newBuilder().setOpenSession(OpenSession.newBuilder().setTimeoutMs(10)).build()))));
    }

    @Test
    void sessionsExpireInClusterTimeAndKeepAlivesExtendThem() {
        final CoordinationState state = new CoordinationState();
        final long idle = open(state, 1, 5_000, 100_000);
        final long kept = open(state, 2, 5_000, 100_000);

        final Command.Builder keepAlive = Command.newBuilder().setKeepAlive(KeepAlive.getDefaultInstance());
        assertTrue(state.apply(3, inSession(keepAlive, kept, 1, 104_000)).hasSessionAck());
        // A command stamped by a node whose clock is behind does not move cluster time back.
        state.apply(4, encode(writeCommand("x", "y").setSubmitTimeMs(50_000).build()));
        assertEquals(104_000, state.clusterTimeMs());
        state.apply(5, encode(writeCommand("x", "z").setSubmitTimeMs(105_001).build()));

        assertEquals(1, state.sessionCount(), "the idle session expired");
        assertEquals(Rejection.Code.UNKNOWN_SESSION, rejectionCode(state.apply(6, inSession(writeCommand("k", "a"), idle, 1, 105_001))));
        assertTrue(state.apply(7, inSession(writeCommand("k", "a"), kept, 2, 105_001)).hasRegisterWritten());
    }

    @Test
    void closingASessionForgetsIt() {
        final CoordinationState state = new CoordinationState();
        final long session = open(state, 1, 10_000, 0);
        final Command.Builder close = Command.newBuilder().setCloseSession(CloseSession.getDefaultInstance());

        assertTrue(state.apply(2, inSession(close, session, 1, 0)).hasSessionAck());
        assertEquals(0, state.sessionCount());
        assertEquals(Rejection.Code.UNKNOWN_SESSION, rejectionCode(state.apply(3, inSession(close, session, 1, 0))));
    }

    @Test
    void sessionsAreInSnapshotsAndValidatedOnLoad() throws Exception {
        final CoordinationState state = new CoordinationState();
        final long session = open(state, 1, 10_000, 1_000);
        final CommandResult first = state.apply(2, inSession(writeCommand("k", "a"), session, 1, 1_000));

        final CoordinationState restored =
                CoordinationState.fromSnapshot(StateSnapshot.parseFrom(state.toSnapshot().toByteArray()));
        assertEquals(first, restored.apply(3, inSession(writeCommand("k", "a"), session, 1, 1_000)), "retry after restore");
        assertEquals(1, restored.digest().getSessionCount());

        final StateSnapshot good = state.toSnapshot();
        final SessionEntry entry = good.getSessions(0);
        for (final SessionEntry bad : List.of(
                entry.toBuilder().setSessionId(5).build(),         // Beyond the last command index.
                entry.toBuilder().setTimeoutMs(1).build(),         // Timeout out of range.
                entry.toBuilder().setLastResult(ByteString.copyFrom(new byte[] {(byte) 0xff})).build(),
                entry.toBuilder().setLastSequence(0).build())) {   // A result without a sequence.
            assertThrows(IllegalArgumentException.class,
                    () -> CoordinationState.fromSnapshot(good.toBuilder().setSessions(0, bad).build()), bad::toString);
        }
    }

    // --- leases ------------------------------------------------------------------------

    private static ByteBuffer acquire(String resource, String owner, long durationMs) {
        return encode(Command.newBuilder().setAcquireLease(
                AcquireLease.newBuilder().setResource(resource).setOwner(owner).setDurationMs(durationMs)).build());
    }

    private static ByteBuffer renew(String resource, long token) {
        return encode(Command.newBuilder().setRenewLease(RenewLease.newBuilder().setResource(resource).setToken(token)).build());
    }

    private static ByteBuffer release(String resource, long token) {
        return encode(Command.newBuilder().setReleaseLease(ReleaseLease.newBuilder().setResource(resource).setToken(token)).build());
    }

    private static ByteBuffer expire(String resource, long token, long renewedAt) {
        return encode(Command.newBuilder().setExpireLease(
                ExpireLease.newBuilder().setResource(resource).setToken(token).setRenewedAt(renewedAt)).build());
    }

    private static QueryResult owner(CoordinationState state, String resource) {
        return state.query(encode(Query.newBuilder().setGetOwner(GetOwner.newBuilder().setResource(resource)).build()));
    }

    @Test
    void aLeaseHasOneOwnerAndItsTokenIsTheGrantIndex() {
        final CoordinationState state = new CoordinationState();

        final Lease lease = state.apply(5, acquire("db", "alice", 10_000)).getLease();
        assertEquals(5, lease.getToken());
        assertEquals("alice", lease.getOwner());
        final CommandResult second = state.apply(6, acquire("db", "bob", 10_000));
        assertEquals(Rejection.Code.LEASE_HELD, rejectionCode(second));
        assertEquals(5, second.getRejection().getCurrentRevision(), "reports the holder's token");
        assertEquals(lease, second.getRejection().getHolder());

        assertTrue(owner(state, "db").getOwner().getHeld());
        assertEquals(lease, owner(state, "db").getOwner().getLease());
        assertFalse(owner(state, "other").getOwner().getHeld());
    }

    @Test
    void renewalsKeepTheTokenAndOnlyTheHolderCanRenewOrRelease() {
        final CoordinationState state = new CoordinationState();
        state.apply(5, acquire("db", "alice", 10_000));

        final Lease renewed = state.apply(9, renew("db", 5)).getLease();
        assertEquals(5, renewed.getToken());
        assertEquals(9, renewed.getRenewedAt());
        assertEquals(Rejection.Code.LEASE_NOT_HELD, rejectionCode(state.apply(10, renew("db", 4))));
        assertFalse(state.apply(11, release("db", 4)).getLeaseEnded().getEnded());
        assertTrue(state.apply(12, release("db", 5)).getLeaseEnded().getEnded());
        assertFalse(owner(state, "db").getOwner().getHeld());

        final Lease next = state.apply(13, acquire("db", "bob", 10_000)).getLease();
        assertTrue(next.getToken() > renewed.getToken(), "a later grant has a higher fencing token");
    }

    @Test
    void anExpiryTakesEffectOnlyForTheRenewalItWasTimedFrom() {
        final CoordinationState state = new CoordinationState();
        state.apply(5, acquire("db", "alice", 10_000));
        state.apply(8, renew("db", 5));

        assertFalse(state.apply(9, expire("db", 5, 5)).getLeaseEnded().getEnded(), "renewed since the timer started");
        assertTrue(owner(state, "db").getOwner().getHeld());
        assertFalse(state.apply(10, expire("db", 4, 8)).getLeaseEnded().getEnded(), "wrong token");
        assertTrue(state.apply(11, expire("db", 5, 8)).getLeaseEnded().getEnded());
        assertFalse(owner(state, "db").getOwner().getHeld());
    }

    @Test
    void invalidLeaseRequestsAreRejected() {
        final CoordinationState state = new CoordinationState();
        assertEquals(Rejection.Code.INVALID_ARGUMENT, rejectionCode(state.apply(1, acquire("", "alice", 10_000))));
        assertEquals(Rejection.Code.INVALID_ARGUMENT, rejectionCode(state.apply(2, acquire("db", "", 10_000))));
        assertEquals(Rejection.Code.INVALID_ARGUMENT, rejectionCode(state.apply(3, acquire("db", "alice", 999))));
        assertEquals(Rejection.Code.INVALID_ARGUMENT, rejectionCode(state.apply(4, acquire("db", "alice", 600_001))));
        assertEquals(0, state.leaseCount());
    }

    @Test
    void leasesAreInSnapshotsAndValidatedOnLoad() throws Exception {
        final CoordinationState state = new CoordinationState();
        state.apply(5, acquire("b", "bob", 10_000));
        state.apply(6, acquire("a", "alice", 10_000));
        state.apply(7, renew("b", 5));

        final StateSnapshot snapshot = state.toSnapshot();
        assertEquals(List.of("a", "b"), snapshot.getLeasesList().stream().map(Lease::getResource).toList());
        final CoordinationState restored = CoordinationState.fromSnapshot(StateSnapshot.parseFrom(snapshot.toByteArray()));
        assertEquals(state.leases(), restored.leases());
        assertEquals(2, restored.digest().getLeaseCount());

        final Lease a = snapshot.getLeases(0);
        for (final StateSnapshot bad : List.of(
                snapshot.toBuilder().setLeases(0, snapshot.getLeases(1)).build(),       // Not sorted.
                snapshot.toBuilder().setLeases(0, a.toBuilder().setRenewedAt(99)).build(), // Beyond the log.
                snapshot.toBuilder().setLeases(0, a.toBuilder().setRenewedAt(1)).build(),  // Renewed before granted.
                snapshot.toBuilder().setLeases(0, a.toBuilder().setDurationMs(1)).build())) {
            assertThrows(IllegalArgumentException.class, () -> CoordinationState.fromSnapshot(bad), bad::toString);
        }
    }

    /** One generated log entry. */
    private record Entry(long index, ByteString command) {}

    /** Reference semantics, written independently of CoordinationState. */
    private static final class Model {
        final Map<String, String> values = new HashMap<>();
        final Map<String, Long> revisions = new HashMap<>();
        final Map<Long, long[]> sessions = new HashMap<>(); // id -> {timeout, lastActive, lastSequence}
        final Map<Long, String> recorded = new HashMap<>(); // id -> result summary for lastSequence
        final Map<String, long[]> leases = new HashMap<>(); // resource -> {token, renewedAt, duration}
        final Map<String, String> owners = new HashMap<>();
        long time;
    }

    /** Applies one entry to the model; returns a summary of the expected result. */
    private static String applyToModel(Model model, long index, byte[] bytes) {
        final Command command;
        try {
            command = Command.parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
            return "rejected:MALFORMED";
        }
        model.time = Math.max(model.time, command.getSubmitTimeMs());
        model.sessions.entrySet().removeIf(e -> e.getValue()[1] + e.getValue()[0] < model.time);
        if (command.getKindCase() == Command.KindCase.KIND_NOT_SET) {
            return "rejected:MALFORMED";
        }
        if (!command.hasSession()) {
            return switch (command.getKindCase()) {
                case OPEN_SESSION -> {
                    final long timeout = command.getOpenSession().getTimeoutMs();
                    if (timeout < 1_000 || timeout > 3_600_000) {
                        yield "rejected:INVALID_ARGUMENT";
                    }
                    model.sessions.put(index, new long[] {timeout, model.time, 0});
                    yield "opened:" + index;
                }
                case KEEP_ALIVE, CLOSE_SESSION -> "rejected:INVALID_ARGUMENT";
                default -> operation(model, index, command);
            };
        }
        final long id = command.getSession().getSessionId();
        final long sequence = command.getSession().getSequence();
        if (command.hasOpenSession() || sequence == 0) {
            return "rejected:INVALID_ARGUMENT";
        }
        final long[] session = model.sessions.get(id);
        if (session == null) {
            return "rejected:UNKNOWN_SESSION";
        }
        session[1] = model.time;
        if (sequence == session[2]) {
            return model.recorded.get(id);
        }
        if (sequence < session[2]) {
            return "rejected:STALE_SEQUENCE";
        }
        if (command.hasCloseSession()) {
            model.sessions.remove(id);
            return "ack";
        }
        final String result = command.hasKeepAlive() ? "ack" : operation(model, index, command);
        session[2] = sequence;
        model.recorded.put(id, result);
        return result;
    }

    private static String operation(Model model, long index, Command command) {
        return switch (command.getKindCase()) {
            case ACQUIRE_LEASE -> {
                final var acquire = command.getAcquireLease();
                if (acquire.getResource().isEmpty() || acquire.getOwner().isEmpty()
                        || acquire.getDurationMs() < 1_000 || acquire.getDurationMs() > 600_000) {
                    yield "rejected:INVALID_ARGUMENT";
                }
                if (model.leases.containsKey(acquire.getResource())) {
                    yield "rejected:LEASE_HELD";
                }
                model.leases.put(acquire.getResource(), new long[] {index, index, acquire.getDurationMs()});
                model.owners.put(acquire.getResource(), acquire.getOwner());
                yield "lease:" + index + ":" + index;
            }
            case RENEW_LEASE -> {
                final long[] lease = model.leases.get(command.getRenewLease().getResource());
                if (lease == null || lease[0] != command.getRenewLease().getToken()) {
                    yield "rejected:LEASE_NOT_HELD";
                }
                lease[1] = index;
                yield "lease:" + lease[0] + ":" + index;
            }
            case RELEASE_LEASE -> {
                final long[] lease = model.leases.get(command.getReleaseLease().getResource());
                final boolean ended = lease != null && lease[0] == command.getReleaseLease().getToken();
                if (ended) {
                    model.leases.remove(command.getReleaseLease().getResource());
                }
                yield "ended:" + ended;
            }
            case EXPIRE_LEASE -> {
                final long[] lease = model.leases.get(command.getExpireLease().getResource());
                final boolean ended = lease != null && lease[0] == command.getExpireLease().getToken()
                        && lease[1] == command.getExpireLease().getRenewedAt();
                if (ended) {
                    model.leases.remove(command.getExpireLease().getResource());
                }
                yield "ended:" + ended;
            }
            default -> registerOp(model, index, command);
        };
    }

    private static String registerOp(Model model, long index, Command command) {
        if (command.hasRegisterWrite()) {
            if (command.getRegisterWrite().getKey().isEmpty()) {
                return "rejected:INVALID_ARGUMENT";
            }
            model.values.put(command.getRegisterWrite().getKey(), command.getRegisterWrite().getValue().toStringUtf8());
            model.revisions.put(command.getRegisterWrite().getKey(), index);
            return "written:" + index;
        }
        final RegisterCompareAndSet cas = command.getRegisterCompareAndSet();
        if (model.revisions.getOrDefault(cas.getKey(), 0L) != cas.getExpectedRevision()) {
            return "rejected:REVISION_MISMATCH";
        }
        model.values.put(cas.getKey(), cas.getValue().toStringUtf8());
        model.revisions.put(cas.getKey(), index);
        return "written:" + index;
    }

    private static String summary(CommandResult result) {
        return switch (result.getKindCase()) {
            case REGISTER_WRITTEN -> "written:" + result.getRegisterWritten().getRevision();
            case REJECTION -> "rejected:" + result.getRejection().getCode();
            case SESSION_OPENED -> "opened:" + result.getSessionOpened().getSessionId();
            case SESSION_ACK -> "ack";
            case LEASE -> "lease:" + result.getLease().getToken() + ":" + result.getLease().getRenewedAt();
            case LEASE_ENDED -> "ended:" + result.getLeaseEnded().getEnded();
            case SHARD_MAP, MEMBERSHIP, SHARD_MAP_CHANGED -> "shards"; // Covered by ShardMapsTest.
            case KIND_NOT_SET -> "unset";
        };
    }

    private static List<Entry> randomLog(SplittableRandom random, Model shadow) {
        final int length = 1 + random.nextInt(300);
        final String[] keys = {"a", "b", "c", "d", "e"};
        final List<Entry> log = new ArrayList<>();
        final List<Long> sessionIds = new ArrayList<>();
        final Map<Long, Long> nextSequence = new HashMap<>();
        long index = 0;
        long clock = 1_000_000;
        for (int i = 0; i < length; i++) {
            index += 1 + (random.nextInt(4) == 0 ? random.nextInt(3) : 0); // Gaps: Ratis's own entries.
            clock += random.nextInt(100) - 20; // Sometimes behind: another node's clock.
            final String key = keys[random.nextInt(keys.length)];
            final String value = "v" + random.nextInt(1000);
            final String resource = random.nextBoolean() ? "x" : "y";
            final long[] held = shadow.leases.get(resource);
            final long heldToken = held == null ? 1 + random.nextInt(50) : (random.nextInt(4) == 0 ? held[0] + 1 : held[0]);
            final long heldRenewal = held == null ? heldToken : (random.nextInt(3) == 0 ? held[1] - 1 : held[1]);
            final Command.Builder command = switch (random.nextInt(19)) {
                case 14 -> Command.newBuilder().setAcquireLease(AcquireLease.newBuilder()
                        .setResource(resource)
                        .setOwner(random.nextBoolean() ? "o1" : "o2")
                        .setDurationMs(random.nextInt(10) == 0 ? 5 : 1_000 + random.nextInt(10_000)));
                case 15 -> Command.newBuilder().setRenewLease(RenewLease.newBuilder().setResource(resource).setToken(heldToken));
                case 16 -> Command.newBuilder().setReleaseLease(ReleaseLease.newBuilder().setResource(resource).setToken(heldToken));
                case 17, 18 -> Command.newBuilder().setExpireLease(ExpireLease.newBuilder()
                        .setResource(resource).setToken(heldToken).setRenewedAt(heldRenewal));
                case 0 -> null; // Malformed bytes.
                case 1 -> Command.newBuilder().setRegisterWrite(
                        RegisterWrite.newBuilder().setKey("").setValue(ByteString.copyFromUtf8(value)));
                case 2, 3, 4 -> {
                    // Compare-and-set, right or wrong about half the time.
                    final long current = shadow.revisions.getOrDefault(key, 0L);
                    final long expected = random.nextBoolean() ? current : current + 1 + random.nextInt(5);
                    yield Command.newBuilder().setRegisterCompareAndSet(RegisterCompareAndSet.newBuilder()
                            .setKey(key).setExpectedRevision(expected).setValue(ByteString.copyFromUtf8(value)));
                }
                case 5 -> Command.newBuilder().setOpenSession(OpenSession.newBuilder()
                        .setTimeoutMs(random.nextInt(8) == 0 ? 10 : 1_000 + random.nextInt(4_000)));
                case 6 -> Command.newBuilder().setKeepAlive(KeepAlive.getDefaultInstance());
                case 7 -> Command.newBuilder().setCloseSession(CloseSession.getDefaultInstance());
                default -> Command.newBuilder().setRegisterWrite(
                        RegisterWrite.newBuilder().setKey(key).setValue(ByteString.copyFromUtf8(value)));
            };
            final byte[] bytes;
            if (command == null) {
                bytes = new byte[] {(byte) random.nextInt(256), (byte) random.nextInt(256)};
            } else {
                if (random.nextInt(5) != 0) {
                    command.setSubmitTimeMs(clock);
                }
                final boolean wantsSession = !command.hasOpenSession()
                        && (command.hasKeepAlive() || command.hasCloseSession() || random.nextInt(3) != 0);
                if (wantsSession && (!sessionIds.isEmpty() || random.nextInt(4) == 0)) {
                    final long id = sessionIds.isEmpty() || random.nextInt(20) == 0
                            ? 1 + random.nextInt(1_000) // Probably not a session.
                            : sessionIds.get(random.nextInt(sessionIds.size()));
                    final long next = nextSequence.getOrDefault(id, 1L);
                    final long sequence = switch (random.nextInt(8)) {
                        case 0 -> Math.max(0, next - 1);                    // A retry (or 0 if none yet).
                        case 1 -> Math.max(1, next - 2 - random.nextInt(3)); // Stale.
                        case 2 -> next + 1 + random.nextInt(3);             // A gap.
                        default -> next;
                    };
                    nextSequence.put(id, Math.max(next, sequence + 1));
                    command.setSession(SessionRef.newBuilder().setSessionId(id).setSequence(sequence));
                }
                bytes = command.build().toByteArray();
            }
            final String expected = applyToModel(shadow, index, bytes);
            if (expected.startsWith("opened:")) {
                sessionIds.add(index);
            }
            log.add(new Entry(index, ByteString.copyFrom(bytes)));
        }
        return log;
    }

    private static List<CommandResult> replay(CoordinationState state, List<Entry> log) {
        final List<CommandResult> results = new ArrayList<>();
        for (final Entry entry : log) {
            results.add(state.apply(entry.index(), entry.command().asReadOnlyByteBuffer()));
        }
        return results;
    }

    @Test
    void randomLogsAreDeterministicMatchTheModelAndSurviveSnapshots() throws Exception {
        for (int seed = 0; seed < 300; seed++) {
            final SplittableRandom random = new SplittableRandom(seed);
            final List<Entry> log = randomLog(random, new Model());

            // 1. Full replay matches the reference model, result by result.
            final CoordinationState full = new CoordinationState();
            final List<CommandResult> fullResults = replay(full, log);
            final Model model = new Model();
            for (int i = 0; i < log.size(); i++) {
                final String expected = applyToModel(model, log.get(i).index(), log.get(i).command().toByteArray());
                assertEquals(expected, summary(fullResults.get(i)), "seed " + seed + " entry " + i);
            }
            assertEquals(model.sessions.size(), full.sessionCount(), "seed " + seed);
            assertEquals(model.time, full.clusterTimeMs(), "seed " + seed);
            assertEquals(model.leases.size(), full.leaseCount(), "seed " + seed);
            for (final Map.Entry<String, String> entry : model.values.entrySet()) {
                assertEquals(entry.getValue(), read(full, entry.getKey()).getValue().toStringUtf8(), "seed " + seed);
                assertEquals((long) model.revisions.get(entry.getKey()), read(full, entry.getKey()).getRevision());
            }
            assertEquals(model.values.size(), full.registerCount(), "seed " + seed);

            // 2. A second replay is identical, down to the snapshot bytes.
            final CoordinationState again = new CoordinationState();
            assertEquals(fullResults, replay(again, log), "seed " + seed);
            assertArrayEquals(full.toSnapshot().toByteArray(), again.toSnapshot().toByteArray(), "seed " + seed);

            // 3. Snapshot at a random point (through bytes) + the rest of the log == full replay.
            final int split = random.nextInt(log.size() + 1);
            final CoordinationState prefix = new CoordinationState();
            replay(prefix, log.subList(0, split));
            final CoordinationState restored =
                    CoordinationState.fromSnapshot(StateSnapshot.parseFrom(prefix.toSnapshot().toByteArray()));
            final List<CommandResult> suffixResults = replay(restored, log.subList(split, log.size()));
            assertEquals(fullResults.subList(split, log.size()), suffixResults, "seed " + seed + " split " + split);
            assertArrayEquals(full.toSnapshot().toByteArray(), restored.toSnapshot().toByteArray(), "seed " + seed);
            assertEquals(full.digest(), restored.digest(), "seed " + seed);
        }
    }
}
