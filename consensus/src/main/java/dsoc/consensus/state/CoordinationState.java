package dsoc.consensus.state;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import dsoc.protocol.statemachine.v1.AcquireLease;
import dsoc.protocol.statemachine.v1.Command;
import dsoc.protocol.statemachine.v1.CommandResult;
import dsoc.protocol.statemachine.v1.ExpireLease;
import dsoc.protocol.statemachine.v1.Lease;
import dsoc.protocol.statemachine.v1.LeaseEnded;
import dsoc.protocol.statemachine.v1.OpenSession;
import dsoc.protocol.statemachine.v1.Owner;
import dsoc.protocol.statemachine.v1.Query;
import dsoc.protocol.statemachine.v1.QueryResult;
import dsoc.protocol.statemachine.v1.RegisterCompareAndSet;
import dsoc.protocol.statemachine.v1.RegisterEntry;
import dsoc.protocol.statemachine.v1.RegisterRead;
import dsoc.protocol.statemachine.v1.RegisterValue;
import dsoc.protocol.statemachine.v1.RegisterWrite;
import dsoc.protocol.statemachine.v1.RegisterWritten;
import dsoc.protocol.statemachine.v1.Rejection;
import dsoc.protocol.statemachine.v1.ReleaseLease;
import dsoc.protocol.statemachine.v1.RenewLease;
import dsoc.protocol.statemachine.v1.SessionAck;
import dsoc.protocol.statemachine.v1.SessionEntry;
import dsoc.protocol.statemachine.v1.SessionOpened;
import dsoc.protocol.statemachine.v1.SessionRef;
import dsoc.protocol.statemachine.v1.ShardMapState;
import dsoc.protocol.statemachine.v1.StateDigest;
import dsoc.protocol.statemachine.v1.StateSnapshot;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * The replicated state: a pure, deterministic function of the committed commands.
 *
 * <p>No clocks, randomness, I/O, threads or Ratis types. Given the same sequence of
 * {@code (index, command)} pairs, every instance reaches the same state and returns the same
 * results, which is what lets every replica stay identical and lets a snapshot plus the rest of
 * the log reproduce exactly the state of a full replay (ROADMAP M4).
 *
 * <p>State today: a map of <em>registers</em>, each holding a value and a revision (the log index
 * of its last write), and client <em>sessions</em>. Registers give the failure-testing harness
 * (M5) linearizable operations to check; lease and ownership commands (M7) are added alongside
 * them.
 *
 * <p><b>Sessions (exactly-once, ROADMAP M6).</b> A client opens a session (its ID is the log index
 * of the {@code OpenSession} command) and numbers its commands 1, 2, 3, ... A command carrying a
 * session is applied at most once per sequence number:
 *
 * <ul>
 *   <li>a sequence above the session's last is applied, and its result recorded;
 *   <li>the session's last sequence again (a retry) returns the recorded result without applying
 *       anything;
 *   <li>a lower sequence is rejected ({@code STALE_SEQUENCE}) without applying anything, so a
 *       request the client gave up on cannot take effect after a later one;
 *   <li>an unknown, closed or expired session is rejected ({@code UNKNOWN_SESSION}).
 * </ul>
 *
 * Gaps are allowed: a client that gives up on a request may move on to the next sequence. Only the
 * last result is recorded, so a client has one command outstanding per session.
 *
 * <p><b>Leases (ROADMAP M7).</b> A lease gives one owner a resource. Its fencing token is the log
 * index of the grant, so a later grant always has a higher token (ROADMAP D4). The state never
 * expires a lease by itself: only an {@code ExpireLease} command does, which the leader submits
 * when its monotonic timer for the lease runs out, and which has no effect if the lease was
 * renewed or re-granted since the timer started. See {@code LeaseKeeper} and ADR-0010.
 *
 * <p><b>Time.</b> Sessions expire after their timeout without a command. Replicas never read a
 * clock: each command may carry the submitting node's wall-clock time, and the state keeps a
 * monotonic <em>cluster time</em>, the largest time seen so far. Clock skew between nodes can only
 * make sessions expire early or late (a liveness issue); a command on an expired session is
 * rejected, never applied twice.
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
    public static final long MIN_SESSION_TIMEOUT_MS = 1_000;
    public static final long MAX_SESSION_TIMEOUT_MS = 3_600_000;
    public static final int MAX_SESSIONS = 100_000;
    public static final int MAX_RESOURCE_BYTES = 256;
    public static final int MAX_OWNER_BYTES = 256;
    public static final long MIN_LEASE_MS = 1_000;
    public static final long MAX_LEASE_MS = 600_000;
    public static final int MAX_LEASES = 100_000;

    private record Register(ByteString value, long revision) {}

    /** Mutable, but only ever touched by the owning state. */
    private static final class Session {
        final long id;
        final long timeoutMs;
        long lastActiveMs;
        long lastSequence;
        ByteString lastResult;

        Session(long id, long timeoutMs, long lastActiveMs, long lastSequence, ByteString lastResult) {
            this.id = id;
            this.timeoutMs = timeoutMs;
            this.lastActiveMs = lastActiveMs;
            this.lastSequence = lastSequence;
            this.lastResult = lastResult;
        }

        long expiresAtMs() {
            return lastActiveMs + timeoutMs;
        }
    }

    // Sorted, so snapshots are canonical: equal states encode to identical bytes.
    private final TreeMap<String, Register> registers = new TreeMap<>();
    private final TreeMap<Long, Session> sessions = new TreeMap<>();
    private final TreeMap<String, Lease> leases = new TreeMap<>();
    private final ShardMaps shardMaps = new ShardMaps();
    // Sessions ordered by expiry time, then ID, for expiring them in order.
    private final TreeSet<Session> byExpiry = new TreeSet<>(
            Comparator.comparingLong(Session::expiresAtMs).thenComparingLong(session -> session.id));
    private long lastCommandIndex;
    private long clusterTimeMs;

    /** Log index of the last command applied, or 0 if none. */
    public long lastCommandIndex() {
        return lastCommandIndex;
    }

    public int registerCount() {
        return registers.size();
    }

    public int sessionCount() {
        return sessions.size();
    }

    public int leaseCount() {
        return leases.size();
    }

    /** The lease on {@code resource}, if one is held. */
    public Optional<Lease> lease(String resource) {
        return Optional.ofNullable(leases.get(resource));
    }

    /** Every held lease, sorted by resource. */
    public List<Lease> leases() {
        return List.copyOf(leases.values());
    }

    public int shardMapCount() {
        return shardMaps.count();
    }

    /** The shard map {@code name}, if it exists. */
    public Optional<ShardMapState> shardMap(String name) {
        return shardMaps.get(name);
    }

    /** Every shard map, sorted by name. */
    public List<ShardMapState> shardMaps() {
        return shardMaps.all();
    }

    /** The largest command time seen so far (ms since the epoch), or 0. */
    public long clusterTimeMs() {
        return clusterTimeMs;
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
        if (decoded.getSubmitTimeMs() > clusterTimeMs) {
            clusterTimeMs = decoded.getSubmitTimeMs();
        }
        expireSessions();
        if (decoded.getKindCase() == Command.KindCase.KIND_NOT_SET) {
            return rejected(Rejection.Code.MALFORMED, "command has no recognized kind", 0);
        }
        if (!decoded.hasSession()) {
            return switch (decoded.getKindCase()) {
                case OPEN_SESSION -> openSession(index, decoded.getOpenSession());
                case KEEP_ALIVE, CLOSE_SESSION -> rejected(Rejection.Code.INVALID_ARGUMENT, "requires a session", 0);
                default -> execute(index, decoded);
            };
        }
        return applyInSession(index, decoded);
    }

    /** Applies a command carrying a session at most once per sequence number. */
    private CommandResult applyInSession(long index, Command command) {
        final SessionRef ref = command.getSession();
        if (command.getKindCase() == Command.KindCase.OPEN_SESSION) {
            return rejected(Rejection.Code.INVALID_ARGUMENT, "open_session must not carry a session", 0);
        }
        if (ref.getSequence() == 0) {
            return rejected(Rejection.Code.INVALID_ARGUMENT, "sequence numbers start at 1", 0);
        }
        final Session session = sessions.get(ref.getSessionId());
        if (session == null) {
            return rejected(Rejection.Code.UNKNOWN_SESSION, "session " + ref.getSessionId() + " is not open", 0);
        }
        touch(session);
        if (ref.getSequence() == session.lastSequence) {
            return decodeResult(session.lastResult); // A retry: answered, not applied again.
        }
        if (ref.getSequence() < session.lastSequence) {
            return rejected(Rejection.Code.STALE_SEQUENCE, "sequence " + ref.getSequence()
                    + " is below the session's last sequence " + session.lastSequence, 0);
        }
        if (command.getKindCase() == Command.KindCase.CLOSE_SESSION) {
            sessions.remove(session.id);
            byExpiry.remove(session);
            return CommandResult.newBuilder().setSessionAck(SessionAck.getDefaultInstance()).build();
        }
        final CommandResult result = command.getKindCase() == Command.KindCase.KEEP_ALIVE
                ? CommandResult.newBuilder().setSessionAck(SessionAck.getDefaultInstance()).build()
                : execute(index, command);
        session.lastSequence = ref.getSequence();
        session.lastResult = result.toByteString();
        return result;
    }

    /** Executes a register or lease command (no session handling). */
    private CommandResult execute(long index, Command command) {
        return switch (command.getKindCase()) {
            case REGISTER_WRITE -> write(index, command.getRegisterWrite());
            case REGISTER_COMPARE_AND_SET -> compareAndSet(index, command.getRegisterCompareAndSet());
            case ACQUIRE_LEASE -> acquire(index, command.getAcquireLease());
            case RENEW_LEASE -> renew(index, command.getRenewLease());
            case RELEASE_LEASE -> release(command.getReleaseLease());
            case EXPIRE_LEASE -> expire(command.getExpireLease());
            case CREATE_SHARD_MAP -> shardMaps.create(index, command.getCreateShardMap());
            case JOIN_SHARD_MAP -> shardMaps.join(index, command.getJoinShardMap());
            case RENEW_MEMBERSHIP -> shardMaps.renew(index, command.getRenewMembership());
            case LEAVE_SHARD_MAP -> shardMaps.leave(index, command.getLeaveShardMap());
            case EXPIRE_MEMBER -> shardMaps.expireMember(index, command.getExpireMember());
            case ACKNOWLEDGE_HANDOFF -> shardMaps.acknowledge(index, command.getAcknowledgeHandoff());
            case EXPIRE_HANDOFF -> shardMaps.expireHandoff(index, command.getExpireHandoff());
            default -> throw new IllegalStateException("not a register or lease command: " + command.getKindCase());
        };
    }

    private CommandResult acquire(long index, AcquireLease acquire) {
        final Rejection invalid = validateName("resource", acquire.getResource(), MAX_RESOURCE_BYTES);
        if (invalid != null) {
            return CommandResult.newBuilder().setRejection(invalid).build();
        }
        final Rejection invalidOwner = validateName("owner", acquire.getOwner(), MAX_OWNER_BYTES);
        if (invalidOwner != null) {
            return CommandResult.newBuilder().setRejection(invalidOwner).build();
        }
        if (acquire.getDurationMs() < MIN_LEASE_MS || acquire.getDurationMs() > MAX_LEASE_MS) {
            return rejected(Rejection.Code.INVALID_ARGUMENT,
                    "lease duration must be from " + MIN_LEASE_MS + " to " + MAX_LEASE_MS + " ms", 0);
        }
        final Lease current = leases.get(acquire.getResource());
        if (current != null) {
            return CommandResult.newBuilder()
                    .setRejection(rejection(Rejection.Code.LEASE_HELD, "held by " + current.getOwner(), current.getToken())
                            .toBuilder()
                            .setHolder(current))
                    .build();
        }
        if (leases.size() >= MAX_LEASES) {
            return rejected(Rejection.Code.RESOURCE_EXHAUSTED, "too many leases", 0);
        }
        final Lease lease = Lease.newBuilder()
                .setResource(acquire.getResource())
                .setOwner(acquire.getOwner())
                .setToken(index)
                .setDurationMs(acquire.getDurationMs())
                .setRenewedAt(index)
                .build();
        leases.put(lease.getResource(), lease);
        return CommandResult.newBuilder().setLease(lease).build();
    }

    private CommandResult renew(long index, RenewLease renew) {
        final Lease current = leases.get(renew.getResource());
        if (current == null || current.getToken() != renew.getToken()) {
            return rejected(Rejection.Code.LEASE_NOT_HELD, "token " + renew.getToken() + " does not hold "
                    + renew.getResource(), current == null ? 0 : current.getToken());
        }
        final Lease renewed = current.toBuilder().setRenewedAt(index).build();
        leases.put(renewed.getResource(), renewed);
        return CommandResult.newBuilder().setLease(renewed).build();
    }

    private CommandResult release(ReleaseLease release) {
        final Lease current = leases.get(release.getResource());
        final boolean ended = current != null && current.getToken() == release.getToken();
        if (ended) {
            leases.remove(release.getResource());
        }
        return leaseEnded(release.getResource(), ended);
    }

    private CommandResult expire(ExpireLease expire) {
        final Lease current = leases.get(expire.getResource());
        final boolean ended = current != null
                && current.getToken() == expire.getToken()
                && current.getRenewedAt() == expire.getRenewedAt();
        if (ended) {
            leases.remove(expire.getResource());
        }
        return leaseEnded(expire.getResource(), ended);
    }

    private static CommandResult leaseEnded(String resource, boolean ended) {
        return CommandResult.newBuilder()
                .setLeaseEnded(LeaseEnded.newBuilder().setEnded(ended).setResource(resource))
                .build();
    }

    private static Rejection validateName(String what, String name, int maxBytes) {
        if (name.isEmpty()) {
            return rejection(Rejection.Code.INVALID_ARGUMENT, what + " must not be empty", 0);
        }
        if (name.getBytes(StandardCharsets.UTF_8).length > maxBytes) {
            return rejection(Rejection.Code.INVALID_ARGUMENT, what + " exceeds " + maxBytes + " bytes", 0);
        }
        return null;
    }

    private CommandResult openSession(long index, OpenSession open) {
        if (open.getTimeoutMs() < MIN_SESSION_TIMEOUT_MS || open.getTimeoutMs() > MAX_SESSION_TIMEOUT_MS) {
            return rejected(Rejection.Code.INVALID_ARGUMENT, "session timeout must be from "
                    + MIN_SESSION_TIMEOUT_MS + " to " + MAX_SESSION_TIMEOUT_MS + " ms", 0);
        }
        if (sessions.size() >= MAX_SESSIONS) {
            return rejected(Rejection.Code.RESOURCE_EXHAUSTED, "too many open sessions", 0);
        }
        final Session session = new Session(index, open.getTimeoutMs(), clusterTimeMs, 0, ByteString.EMPTY);
        sessions.put(index, session);
        byExpiry.add(session);
        return CommandResult.newBuilder()
                .setSessionOpened(SessionOpened.newBuilder().setSessionId(index).setTimeoutMs(open.getTimeoutMs()))
                .build();
    }

    /** Records activity at the current cluster time. */
    private void touch(Session session) {
        byExpiry.remove(session);
        session.lastActiveMs = clusterTimeMs;
        byExpiry.add(session);
    }

    /** Removes every session idle for longer than its timeout, in cluster time. */
    private void expireSessions() {
        while (!byExpiry.isEmpty() && byExpiry.first().expiresAtMs() < clusterTimeMs) {
            sessions.remove(byExpiry.pollFirst().id);
        }
    }

    private static CommandResult decodeResult(ByteString bytes) {
        try {
            return CommandResult.parseFrom(bytes);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("recorded session result is corrupt", e);
        }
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
            case GET_OWNER -> {
                final Lease lease = leases.get(decoded.getGetOwner().getResource());
                final Owner.Builder owner = Owner.newBuilder().setHeld(lease != null);
                if (lease != null) {
                    owner.setLease(lease);
                }
                yield QueryResult.newBuilder().setOwner(owner).build();
            }
            case GET_SHARD_MAP -> shardMaps.get(decoded.getGetShardMap().getMap())
                    .map(map -> QueryResult.newBuilder().setShardMap(map).build())
                    .orElseGet(() -> QueryResult.newBuilder()
                            .setRejection(rejection(Rejection.Code.UNKNOWN_SHARD_MAP,
                                    "no shard map " + decoded.getGetShardMap().getMap(), 0))
                            .build());
            case KIND_NOT_SET -> QueryResult.newBuilder()
                    .setRejection(rejection(Rejection.Code.MALFORMED, "query has no recognized kind", 0))
                    .build();
        };
    }

    /** The complete state, canonically ordered. */
    public StateSnapshot toSnapshot() {
        final StateSnapshot.Builder snapshot = StateSnapshot.newBuilder()
                .setLastCommandIndex(lastCommandIndex)
                .setClusterTimeMs(clusterTimeMs);
        for (final Map.Entry<String, Register> entry : registers.entrySet()) {
            snapshot.addRegisters(RegisterEntry.newBuilder()
                    .setKey(entry.getKey())
                    .setValue(entry.getValue().value())
                    .setRevision(entry.getValue().revision()));
        }
        for (final Session session : sessions.values()) {
            snapshot.addSessions(SessionEntry.newBuilder()
                    .setSessionId(session.id)
                    .setTimeoutMs(session.timeoutMs)
                    .setLastActiveMs(session.lastActiveMs)
                    .setLastSequence(session.lastSequence)
                    .setLastResult(session.lastResult));
        }
        snapshot.addAllLeases(leases.values());
        snapshot.addAllShardMaps(shardMaps.all());
        return snapshot.build();
    }

    /**
     * Rebuilds a state from a snapshot.
     *
     * @throws IllegalArgumentException if the snapshot is internally inconsistent (unsorted or
     *     duplicate keys or sessions, revisions or session IDs outside {@code [1,
     *     lastCommandIndex]}, session timeouts out of range, undecodable session results)
     */
    public static CoordinationState fromSnapshot(StateSnapshot snapshot) {
        final CoordinationState state = new CoordinationState();
        state.lastCommandIndex = snapshot.getLastCommandIndex();
        state.clusterTimeMs = snapshot.getClusterTimeMs();
        long previousSession = 0;
        for (final SessionEntry entry : snapshot.getSessionsList()) {
            if (entry.getSessionId() <= previousSession || entry.getSessionId() > state.lastCommandIndex) {
                throw new IllegalArgumentException("snapshot session " + entry.getSessionId()
                        + " is out of order or outside [1, " + state.lastCommandIndex + "]");
            }
            if (entry.getTimeoutMs() < MIN_SESSION_TIMEOUT_MS || entry.getTimeoutMs() > MAX_SESSION_TIMEOUT_MS) {
                throw new IllegalArgumentException("snapshot session " + entry.getSessionId() + " has timeout "
                        + entry.getTimeoutMs());
            }
            final CommandResult recorded;
            try {
                recorded = CommandResult.parseFrom(entry.getLastResult());
            } catch (InvalidProtocolBufferException e) {
                throw new IllegalArgumentException("snapshot session " + entry.getSessionId() + " has a corrupt result", e);
            }
            if ((entry.getLastSequence() > 0) != (recorded.getKindCase() != CommandResult.KindCase.KIND_NOT_SET)) {
                throw new IllegalArgumentException("snapshot session " + entry.getSessionId()
                        + " has a result that does not match its last sequence " + entry.getLastSequence());
            }
            final Session session = new Session(entry.getSessionId(), entry.getTimeoutMs(), entry.getLastActiveMs(),
                    entry.getLastSequence(), entry.getLastResult());
            state.sessions.put(session.id, session);
            state.byExpiry.add(session);
            previousSession = entry.getSessionId();
        }
        String previousResource = null;
        for (final Lease lease : snapshot.getLeasesList()) {
            if (previousResource != null && previousResource.compareTo(lease.getResource()) >= 0) {
                throw new IllegalArgumentException("snapshot leases are not strictly sorted at " + lease.getResource());
            }
            if (lease.getToken() < 1 || lease.getRenewedAt() < lease.getToken() || lease.getRenewedAt() > state.lastCommandIndex) {
                throw new IllegalArgumentException("snapshot lease on " + lease.getResource() + " has token "
                        + lease.getToken() + " and renewal " + lease.getRenewedAt() + " outside [1, "
                        + state.lastCommandIndex + "]");
            }
            if (lease.getDurationMs() < MIN_LEASE_MS || lease.getDurationMs() > MAX_LEASE_MS) {
                throw new IllegalArgumentException("snapshot lease on " + lease.getResource() + " has duration "
                        + lease.getDurationMs());
            }
            state.leases.put(lease.getResource(), lease);
            previousResource = lease.getResource();
        }
        state.shardMaps.restore(snapshot.getShardMapsList(), state.lastCommandIndex);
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
                .setSessionCount(sessions.size())
                .setLeaseCount(leases.size())
                .setShardMapCount(shardMaps.count())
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
