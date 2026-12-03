package dsoc.consensus.state;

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
import dsoc.protocol.statemachine.v1.RegisterWritten;
import dsoc.protocol.statemachine.v1.Rejection;
import dsoc.protocol.statemachine.v1.StateDigest;
import dsoc.protocol.statemachine.v1.StateSnapshot;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Map;
import java.util.TreeMap;

/**
 * The replicated state: a pure, deterministic function of the committed commands.
 *
 * <p>No clocks, randomness, I/O, threads or Ratis types. Given the same sequence of
 * {@code (index, command)} pairs, every instance reaches the same state and returns the same
 * results, which is what lets every replica stay identical and lets a snapshot plus the rest of
 * the log reproduce exactly the state of a full replay (ROADMAP M4).
 *
 * <p>State today: a map of <em>registers</em>, each holding a value and a revision (the log index
 * of its last write). Registers give the failure-testing harness (M5) linearizable operations to
 * check; lease and ownership commands (M7) are added alongside them.
 *
 * <p>Invalid input never throws: malformed or invalid commands produce a {@link Rejection} result,
 * identically on every replica. The only exception is a non-increasing log index, which means the
 * caller is replaying the log wrongly.
 *
 * <p>Not thread-safe; the owner serializes access.
 */
public final class CoordinationState {

    public static final int MAX_KEY_BYTES = 256;
    public static final int MAX_VALUE_BYTES = 64 * 1024;

    private record Register(ByteString value, long revision) {}

    // Sorted, so snapshots are canonical: equal states encode to identical bytes.
    private final TreeMap<String, Register> registers = new TreeMap<>();
    private long lastCommandIndex;

    /** Log index of the last command applied, or 0 if none. */
    public long lastCommandIndex() {
        return lastCommandIndex;
    }

    public int registerCount() {
        return registers.size();
    }

    /**
     * Applies the command stored at log {@code index}.
     *
     * @param command the encoded {@link Command}; consumed
     * @throws IllegalStateException if {@code index} is not greater than the last applied index
     */
    public CommandResult apply(long index, ByteBuffer command) {
        if (index <= lastCommandIndex) {
            throw new IllegalStateException(
                    "command index " + index + " is not after the last applied index " + lastCommandIndex);
        }
        lastCommandIndex = index;

        final Command decoded;
        try {
            decoded = Command.parseFrom(command);
        } catch (InvalidProtocolBufferException e) {
            return rejected(Rejection.Code.MALFORMED, "cannot decode command", 0);
        }
        return switch (decoded.getKindCase()) {
            case REGISTER_WRITE -> write(index, decoded.getRegisterWrite());
            case REGISTER_COMPARE_AND_SET -> compareAndSet(index, decoded.getRegisterCompareAndSet());
            case KIND_NOT_SET -> rejected(Rejection.Code.MALFORMED, "command has no recognized kind", 0);
        };
    }

    /** Answers a read-only query from the current state. Never changes the state. */
    public QueryResult query(ByteBuffer query) {
        final Query decoded;
        try {
            decoded = Query.parseFrom(query);
        } catch (InvalidProtocolBufferException e) {
            return QueryResult.newBuilder()
                    .setRejection(rejection(Rejection.Code.MALFORMED, "cannot decode query", 0))
                    .build();
        }
        return switch (decoded.getKindCase()) {
            case REGISTER_READ -> read(decoded.getRegisterRead());
            case STATE_DIGEST -> QueryResult.newBuilder().setStateDigest(digest()).build();
            case KIND_NOT_SET -> QueryResult.newBuilder()
                    .setRejection(rejection(Rejection.Code.MALFORMED, "query has no recognized kind", 0))
                    .build();
        };
    }

    /** The complete state, canonically ordered. */
    public StateSnapshot toSnapshot() {
        final StateSnapshot.Builder snapshot = StateSnapshot.newBuilder().setLastCommandIndex(lastCommandIndex);
        for (final Map.Entry<String, Register> entry : registers.entrySet()) {
            snapshot.addRegisters(RegisterEntry.newBuilder()
                    .setKey(entry.getKey())
                    .setValue(entry.getValue().value())
                    .setRevision(entry.getValue().revision()));
        }
        return snapshot.build();
    }

    /**
     * Rebuilds a state from a snapshot.
     *
     * @throws IllegalArgumentException if the snapshot is internally inconsistent (unsorted or
     *     duplicate keys, revisions outside {@code [1, lastCommandIndex]})
     */
    public static CoordinationState fromSnapshot(StateSnapshot snapshot) {
        final CoordinationState state = new CoordinationState();
        state.lastCommandIndex = snapshot.getLastCommandIndex();
        String previousKey = null;
        for (final RegisterEntry entry : snapshot.getRegistersList()) {
            if (previousKey != null && previousKey.compareTo(entry.getKey()) >= 0) {
                throw new IllegalArgumentException("snapshot registers are not strictly sorted at key " + entry.getKey());
            }
            if (entry.getRevision() < 1 || entry.getRevision() > state.lastCommandIndex) {
                throw new IllegalArgumentException("snapshot register " + entry.getKey() + " has revision "
                        + entry.getRevision() + " outside [1, " + state.lastCommandIndex + "]");
            }
            state.registers.put(entry.getKey(), new Register(entry.getValue(), entry.getRevision()));
            previousKey = entry.getKey();
        }
        return state;
    }

    /** SHA-256 of the canonical snapshot encoding, for comparing replicas. O(state size). */
    public StateDigest digest() {
        final MessageDigest sha256;
        try {
            sha256 = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by every Java platform", e);
        }
        return StateDigest.newBuilder()
                .setLastCommandIndex(lastCommandIndex)
                .setSha256(ByteString.copyFrom(sha256.digest(toSnapshot().toByteArray())))
                .setRegisterCount(registers.size())
                .build();
    }

    private CommandResult write(long index, RegisterWrite write) {
        final Rejection invalid = validate(write.getKey(), write.getValue());
        if (invalid != null) {
            return CommandResult.newBuilder().setRejection(invalid).build();
        }
        registers.put(write.getKey(), new Register(write.getValue(), index));
        return written(index);
    }

    private CommandResult compareAndSet(long index, RegisterCompareAndSet cas) {
        final Rejection invalid = validate(cas.getKey(), cas.getValue());
        if (invalid != null) {
            return CommandResult.newBuilder().setRejection(invalid).build();
        }
        final Register current = registers.get(cas.getKey());
        final long currentRevision = current == null ? 0 : current.revision();
        if (currentRevision != cas.getExpectedRevision()) {
            return rejected(
                    Rejection.Code.REVISION_MISMATCH,
                    "expected revision " + cas.getExpectedRevision() + ", found " + currentRevision,
                    currentRevision);
        }
        registers.put(cas.getKey(), new Register(cas.getValue(), index));
        return written(index);
    }

    private QueryResult read(RegisterRead read) {
        final Register register = registers.get(read.getKey());
        final RegisterValue.Builder value = RegisterValue.newBuilder();
        if (register != null) {
            value.setFound(true).setValue(register.value()).setRevision(register.revision());
        }
        return QueryResult.newBuilder().setRegisterValue(value).build();
    }

    private static Rejection validate(String key, ByteString value) {
        if (key.isEmpty()) {
            return rejection(Rejection.Code.INVALID_ARGUMENT, "key must not be empty", 0);
        }
        if (key.getBytes(StandardCharsets.UTF_8).length > MAX_KEY_BYTES) {
            return rejection(Rejection.Code.INVALID_ARGUMENT, "key exceeds " + MAX_KEY_BYTES + " bytes", 0);
        }
        if (value.size() > MAX_VALUE_BYTES) {
            return rejection(Rejection.Code.INVALID_ARGUMENT, "value exceeds " + MAX_VALUE_BYTES + " bytes", 0);
        }
        return null;
    }

    private static CommandResult written(long revision) {
        return CommandResult.newBuilder()
                .setRegisterWritten(RegisterWritten.newBuilder().setRevision(revision))
                .build();
    }

    private static CommandResult rejected(Rejection.Code code, String message, long currentRevision) {
        return CommandResult.newBuilder().setRejection(rejection(code, message, currentRevision)).build();
    }

    private static Rejection rejection(Rejection.Code code, String message, long currentRevision) {
        return Rejection.newBuilder()
                .setCode(code)
                .setMessage(message)
                .setCurrentRevision(currentRevision)
                .build();
    }
}
