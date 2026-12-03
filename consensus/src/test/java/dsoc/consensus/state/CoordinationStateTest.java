package dsoc.consensus.state;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import dsoc.protocol.statemachine.v1.Command;
import dsoc.protocol.statemachine.v1.CommandResult;
import dsoc.protocol.statemachine.v1.Query;
import dsoc.protocol.statemachine.v1.QueryResult;
import dsoc.protocol.statemachine.v1.RegisterCompareAndSet;
import dsoc.protocol.statemachine.v1.RegisterEntry;
import dsoc.protocol.statemachine.v1.RegisterRead;
import dsoc.protocol.statemachine.v1.RegisterValue;
import dsoc.protocol.statemachine.v1.RegisterWrite;
import dsoc.protocol.statemachine.v1.Rejection;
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

    /** One generated log entry. */
    private record Entry(long index, ByteString command) {}

    /** Reference semantics, written independently of CoordinationState. */
    private static final class Model {
        final Map<String, String> values = new HashMap<>();
        final Map<String, Long> revisions = new HashMap<>();
    }

    private static List<Entry> randomLog(SplittableRandom random, Model shadow) {
        final int length = 1 + random.nextInt(300);
        final String[] keys = {"a", "b", "c", "d", "e"};
        final List<Entry> log = new ArrayList<>();
        long index = 0;
        for (int i = 0; i < length; i++) {
            index += 1 + (random.nextInt(4) == 0 ? random.nextInt(3) : 0); // Gaps: Ratis's own entries.
            final String key = keys[random.nextInt(keys.length)];
            final String value = "v" + random.nextInt(1000);
            final byte[] command = switch (random.nextInt(10)) {
                case 0 -> new byte[] {(byte) random.nextInt(256), (byte) random.nextInt(256)}; // Usually malformed.
                case 1 -> write("", value).array(); // Invalid.
                case 2, 3, 4 -> {
                    // Compare-and-set, right or wrong about half the time.
                    final long current = shadow.revisions.getOrDefault(key, 0L);
                    final long expected = random.nextBoolean() ? current : current + 1 + random.nextInt(5);
                    yield cas(key, expected, value).array();
                }
                default -> write(key, value).array();
            };
            applyToModel(shadow, index, command);
            log.add(new Entry(index, ByteString.copyFrom(command)));
        }
        return log;
    }

    /** Applies one entry to the model; returns the expected written revision, or -1 if rejected. */
    private static long applyToModel(Model model, long index, byte[] bytes) {
        final Command command;
        try {
            command = Command.parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
            return -1;
        }
        if (command.hasRegisterWrite() && !command.getRegisterWrite().getKey().isEmpty()) {
            model.values.put(command.getRegisterWrite().getKey(), command.getRegisterWrite().getValue().toStringUtf8());
            model.revisions.put(command.getRegisterWrite().getKey(), index);
            return index;
        }
        if (command.hasRegisterCompareAndSet()) {
            final RegisterCompareAndSet cas = command.getRegisterCompareAndSet();
            if (model.revisions.getOrDefault(cas.getKey(), 0L) == cas.getExpectedRevision()) {
                model.values.put(cas.getKey(), cas.getValue().toStringUtf8());
                model.revisions.put(cas.getKey(), index);
                return index;
            }
        }
        return -1;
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
                final long expected = applyToModel(model, log.get(i).index(), log.get(i).command().toByteArray());
                final CommandResult actual = fullResults.get(i);
                if (expected < 0) {
                    assertTrue(actual.hasRejection(), "seed " + seed + " entry " + i + ": " + actual);
                } else {
                    assertEquals(expected, actual.getRegisterWritten().getRevision(), "seed " + seed + " entry " + i);
                }
            }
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
