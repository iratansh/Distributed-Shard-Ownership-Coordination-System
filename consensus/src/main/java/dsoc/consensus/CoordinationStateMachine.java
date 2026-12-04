package dsoc.consensus;

import dsoc.consensus.snapshot.SnapshotFile;
import dsoc.consensus.state.CoordinationState;
import dsoc.core.logging.Logger;
import dsoc.observability.Metrics;
import dsoc.protocol.statemachine.v1.Command;
import dsoc.protocol.statemachine.v1.CommandResult;
import dsoc.protocol.statemachine.v1.ExpireHandoff;
import dsoc.protocol.statemachine.v1.ExpireLease;
import dsoc.protocol.statemachine.v1.ExpireMember;
import dsoc.protocol.statemachine.v1.Lease;
import dsoc.protocol.statemachine.v1.MemberLease;
import dsoc.protocol.statemachine.v1.ShardAssignment;
import dsoc.protocol.statemachine.v1.ShardMapState;
import dsoc.protocol.statemachine.v1.QueryResult;
import dsoc.protocol.statemachine.v1.StateSnapshot;
import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.server.storage.FileInfo;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.apache.ratis.statemachine.impl.SimpleStateMachineStorage;
import org.apache.ratis.statemachine.impl.SingleFileSnapshotInfo;
import org.apache.ratis.thirdparty.com.google.protobuf.UnsafeByteOperations;
import org.apache.ratis.util.LifeCycle;

/**
 * Connects the deterministic {@link CoordinationState} to Ratis: applies committed entries, answers
 * queries, and takes and loads snapshots.
 *
 * <p>Threading: Ratis calls {@link #applyTransaction}, {@link #takeSnapshot} and the lifecycle
 * methods from its state-machine updater thread, and {@link #query} from other threads. All access
 * to {@code state} goes through {@code lock}: applies and snapshot loads take the write lock,
 * queries and snapshot captures the read lock. The applied index is updated under the write lock
 * together with the state, so a snapshot always pairs a state with the index it reflects.
 *
 * <p>Results, including rejections, are returned as successful replies; an entry's apply never
 * fails. (Ratis logs a failed apply as an error on every replica.)
 *
 * <p>Lifecycle: Ratis requires a state machine that accepts installed snapshots to track its own
 * {@link LifeCycle}: {@code RUNNING} after {@link #initialize}, {@code PAUSED} after
 * {@link #pause} (called before a snapshot from the leader replaces the local files), and
 * {@code RUNNING} again after {@link #reinitialize}. Without this, Ratis's apply thread fails its
 * precondition after an install and the member shuts down.
 *
 * <p>Expiry: while this member is the leader, a {@link LeaseKeeper} times every lease, shard map
 * membership and shard handoff, and submits their expiry commands through this member's Raft
 * server (ADR-0010, ADR-0011). After applying a command that touched a lease or a shard map, the
 * state machine tells the keeper that group's current timed entries.
 */
public final class CoordinationStateMachine extends BaseStateMachine {

    /** Told about every lease change this replica applies, in log order, on Ratis's apply thread. */
    @FunctionalInterface
    public interface LeaseListener {
        /** The lease on {@code resource} is now {@code lease} (empty: free), as of log {@code index}. */
        void leaseChanged(String resource, Optional<Lease> lease, long index);
    }

    /**
     * A resource's lease as this replica has applied it (not linearizable).
     *
     * @param lease the lease, or empty if free
     * @param asOfIndex the last log index this replica had applied
     */
    public record LocalOwner(Optional<Lease> lease, long asOfIndex) {}

    private final SimpleStateMachineStorage storage = new SimpleStateMachineStorage();
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private final Logger log;
    private final AtomicLong snapshotsInstalled = new AtomicLong();
    private final LeaseKeeper leaseKeeper;
    // Expiry commands use their own client ID and call IDs, so Ratis never deduplicates them.
    private final ClientId clientId = ClientId.randomId();
    private final AtomicLong callIds = new AtomicLong();
    private CoordinationState state = new CoordinationState(); // Guarded by lock.
    private volatile RaftServer server;
    private volatile LeaseListener leaseListener = (resource, lease, index) -> {};

    private final Metrics.Histogram applySeconds;
    private final Metrics.Histogram snapshotSeconds;

    public CoordinationStateMachine(Logger log) {
        this(log, Metrics.NOOP);
    }

    /** @param metrics records apply and snapshot times (ROADMAP M10) */
    public CoordinationStateMachine(Logger log, Metrics metrics) {
        this.log = log;
        this.applySeconds = metrics.histogram("dsoc_statemachine_apply_seconds",
                "Time to apply one committed entry to the state, including the lock");
        this.snapshotSeconds = metrics.histogram("dsoc_statemachine_snapshot_seconds",
                "Time to capture and durably write a snapshot");
        metrics.gauge("dsoc_statemachine_applied_index", "Last applied command index", Map.of(),
                () -> (double) lastCommandIndex());
        this.leaseKeeper = new LeaseKeeper(this::submitInternal, log.child("leases"));
    }

    @Override
    public SimpleStateMachineStorage getStateMachineStorage() {
        return storage;
    }

    @Override
    public void initialize(RaftServer server, RaftGroupId groupId, RaftStorage raftStorage) throws IOException {
        getLifeCycle().startAndTransition(() -> {
            super.initialize(server, groupId, raftStorage);
            this.server = server;
            storage.init(raftStorage);
            final File snapshotDir = raftStorage.getStorageDir().getStateMachineDir();
            final int removed = SnapshotFile.deleteTemporaryFiles(snapshotDir.toPath());
            if (removed > 0) {
                log.info("removed {} temporary file(s) left by an interrupted snapshot", removed);
            }
            load(storage.getLatestSnapshot());
        });
    }

    /** Called by Ratis before it installs a snapshot received from the leader. */
    @Override
    public void pause() {
        getLifeCycle().transition(LifeCycle.State.PAUSING);
        getLifeCycle().transition(LifeCycle.State.PAUSED);
    }

    /** Called by Ratis after it installed a snapshot received from the leader. */
    @Override
    public void reinitialize() throws IOException {
        load(storage.loadLatestSnapshot());
        if (getLifeCycleState() == LifeCycle.State.PAUSED) {
            getLifeCycle().transition(LifeCycle.State.STARTING);
            getLifeCycle().transition(LifeCycle.State.RUNNING);
        }
        snapshotsInstalled.incrementAndGet();
        log.info("installed snapshot from the leader");
    }

    @Override
    public CompletableFuture<Message> applyTransaction(TransactionContext transaction) {
        final LogEntryProto entry = transaction.getLogEntry();
        final CommandResult result;
        final String leaseResource;
        final Optional<Lease> lease;
        final String shardMapName;
        final Optional<ShardMapState> shardMap;
        final long started = System.nanoTime();
        lock.writeLock().lock();
        try {
            result = state.apply(
                    entry.getIndex(), entry.getStateMachineLogEntry().getLogData().asReadOnlyByteBuffer());
            updateLastAppliedTermIndex(entry.getTerm(), entry.getIndex());
            leaseResource = result.hasLease() ? result.getLease().getResource()
                    : result.hasLeaseEnded() ? result.getLeaseEnded().getResource()
                    : null;
            lease = leaseResource == null ? Optional.empty() : state.lease(leaseResource);
            shardMapName = result.hasShardMap() ? result.getShardMap().getName()
                    : result.hasMembership() ? result.getMembership().getMap()
                    : result.hasShardMapChanged() ? result.getShardMapChanged().getMap()
                    : null;
            shardMap = shardMapName == null ? Optional.empty() : state.shardMap(shardMapName);
        } finally {
            lock.writeLock().unlock();
        }
        applySeconds.observeNanos(System.nanoTime() - started);
        if (leaseResource != null) {
            leaseKeeper.changed(leaseGroup(leaseResource), lease.map(CoordinationStateMachine::timed).stream().toList());
            leaseListener.leaseChanged(leaseResource, lease, entry.getIndex());
        }
        if (shardMap.isPresent()) {
            leaseKeeper.changed(shardGroup(shardMapName), timed(shardMap.get()));
        }
        return CompletableFuture.completedFuture(toMessage(result.toByteArray()));
    }

    @Override
    public CompletableFuture<Message> query(Message request) {
        final QueryResult result;
        lock.readLock().lock();
        try {
            result = state.query(request.getContent().asReadOnlyByteBuffer());
        } finally {
            lock.readLock().unlock();
        }
        return CompletableFuture.completedFuture(toMessage(result.toByteArray()));
    }

    @Override
    public long takeSnapshot() throws IOException {
        final long started = System.nanoTime();
        final TermIndex last;
        final StateSnapshot snapshot;
        lock.readLock().lock();
        try {
            last = getLastAppliedTermIndex();
            snapshot = state.toSnapshot();
        } finally {
            lock.readLock().unlock();
        }
        if (last == null || last.getIndex() < 0) {
            return RaftLog.INVALID_LOG_INDEX;
        }
        final File file = storage.getSnapshotFile(last.getTerm(), last.getIndex());
        final SnapshotFile.Written written = SnapshotFile.write(file, last.getTerm(), last.getIndex(), snapshot);
        storage.updateLatestSnapshot(new SingleFileSnapshotInfo(new FileInfo(written.file(), written.md5()), last));
        snapshotSeconds.observeNanos(System.nanoTime() - started);
        log.info("took snapshot at index {} ({} registers)", last.getIndex(), snapshot.getRegistersCount());
        return last.getIndex();
    }

    @Override
    public void notifyLeaderChanged(RaftGroupMemberId groupMemberId, RaftPeerId newLeaderId) {
        log.info("leader is now node {}", newLeaderId);
        if (!groupMemberId.getPeerId().equals(newLeaderId)) {
            leaseKeeper.lostLeadership();
        }
    }

    /** This member is now the leader and has committed an entry in its term. */
    @Override
    public void notifyLeaderReady() {
        leaseKeeper.becameLeader(this::timedEntries);
    }

    @Override
    public void notifyNotLeader(Collection<TransactionContext> pendingEntries) {
        leaseKeeper.lostLeadership();
    }

    @Override
    public void close() throws IOException {
        leaseKeeper.close();
        super.close();
    }

    /** Sets the listener for applied lease changes (replacing any previous one). */
    public void setLeaseListener(LeaseListener listener) {
        this.leaseListener = listener;
    }

    /** The lease on {@code resource} and the applied index, read together. */
    public LocalOwner localOwner(String resource) {
        lock.readLock().lock();
        try {
            final TermIndex applied = getLastAppliedTermIndex();
            return new LocalOwner(state.lease(resource), applied == null ? 0 : Math.max(0, applied.getIndex()));
        } finally {
            lock.readLock().unlock();
        }
    }

    /** Every held lease, as applied on this replica. */
    public List<Lease> leases() {
        lock.readLock().lock();
        try {
            return state.leases();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * How many leases, memberships and handoffs this member's keeper is timing (0 unless it is the
     * leader). For tests.
     */
    public CompletableFuture<Integer> timedLeases() {
        return leaseKeeper.timedCount();
    }

    /** The shard map {@code name} as applied on this replica (not linearizable). */
    public Optional<ShardMapState> localShardMap(String name) {
        lock.readLock().lock();
        try {
            return state.shardMap(name);
        } finally {
            lock.readLock().unlock();
        }
    }

    // ------------------------------------------------------------------ timed entries

    private List<LeaseKeeper.Timed> timedEntries() {
        final List<LeaseKeeper.Timed> entries = new ArrayList<>();
        lock.readLock().lock();
        try {
            state.leases().forEach(lease -> entries.add(timed(lease)));
            state.shardMaps().forEach(map -> entries.addAll(timed(map)));
        } finally {
            lock.readLock().unlock();
        }
        return entries;
    }

    private static String leaseGroup(String resource) {
        return "lease:" + resource;
    }

    private static String shardGroup(String map) {
        return "shards:" + map;
    }

    private static LeaseKeeper.Timed timed(Lease lease) {
        return new LeaseKeeper.Timed(
                leaseGroup(lease.getResource()), lease.getResource(), lease.getToken(), lease.getRenewedAt(),
                lease.getDurationMs(),
                Command.newBuilder().setExpireLease(ExpireLease.newBuilder()
                        .setResource(lease.getResource())
                        .setToken(lease.getToken())
                        .setRenewedAt(lease.getRenewedAt())).build());
    }

    /**
     * A shard map's memberships, and its handoffs. A handoff's deadline is the old owner's
     * membership duration after the handoff started: an owner that learned it still owned the
     * shard from a renewal sent before the handoff began has stopped by then (ADR-0011).
     */
    private static List<LeaseKeeper.Timed> timed(ShardMapState map) {
        final String group = shardGroup(map.getName());
        final List<LeaseKeeper.Timed> entries = new ArrayList<>();
        final Map<String, Long> durations = new HashMap<>();
        for (final MemberLease member : map.getMembersList()) {
            durations.put(member.getMember(), member.getDurationMs());
            entries.add(new LeaseKeeper.Timed(
                    group, "member:" + member.getMember(), member.getToken(), member.getRenewedAt(), member.getDurationMs(),
                    Command.newBuilder().setExpireMember(ExpireMember.newBuilder()
                            .setMap(map.getName())
                            .setMember(member.getMember())
                            .setToken(member.getToken())
                            .setRenewedAt(member.getRenewedAt())).build()));
        }
        for (final ShardAssignment shard : map.getShardsList()) {
            if (shard.getState() == ShardAssignment.State.HANDING_OFF) {
                entries.add(new LeaseKeeper.Timed(
                        group, "handoff:" + shard.getShard(), shard.getToken(), shard.getSince(),
                        durations.getOrDefault(shard.getOwner(), CoordinationState.MAX_LEASE_MS),
                        Command.newBuilder().setExpireHandoff(ExpireHandoff.newBuilder()
                                .setMap(map.getName())
                                .setShard(shard.getShard())
                                .setToken(shard.getToken())
                                .setSince(shard.getSince())).build()));
            }
        }
        return entries;
    }

    /** Submits a command through this member's Raft server; completes with its applied result. */
    private CompletableFuture<CommandResult> submitInternal(Command command) {
        final RaftServer raft = server;
        if (raft == null) {
            return CompletableFuture.failedFuture(new IllegalStateException("not initialized"));
        }
        final RaftClientRequest request = RaftClientRequest.newBuilder()
                .setClientId(clientId)
                .setServerId(raft.getId())
                .setGroupId(getGroupId())
                .setCallId(callIds.incrementAndGet())
                .setMessage(toMessage(command.toByteArray()))
                .setType(RaftClientRequest.writeRequestType())
                .build();
        try {
            return raft.submitClientRequestAsync(request).thenApply(reply -> {
                if (!reply.isSuccess()) {
                    throw new CompletionException(reply.getException());
                }
                try {
                    return CommandResult.parseFrom(reply.getMessage().getContent().asReadOnlyByteBuffer());
                } catch (IOException e) {
                    throw new CompletionException(e);
                }
            });
        } catch (IOException | RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /** Log index of the last command this replica applied (0 if none). For tests and diagnostics. */
    public long lastCommandIndex() {
        lock.readLock().lock();
        try {
            return state.lastCommandIndex();
        } finally {
            lock.readLock().unlock();
        }
    }

    /** How many snapshots this replica has installed from a leader since it started. */
    public long snapshotsInstalled() {
        return snapshotsInstalled.get();
    }

    private void load(SingleFileSnapshotInfo snapshot) throws IOException {
        if (snapshot == null) {
            log.info("no snapshot found; the state is rebuilt from the whole log");
            return;
        }
        final Path file = snapshot.getFile().getPath();
        final TermIndex termIndex = snapshot.getTermIndex();
        final StateSnapshot contents = SnapshotFile.read(file, termIndex.getTerm(), termIndex.getIndex());
        final CoordinationState loaded;
        try {
            loaded = CoordinationState.fromSnapshot(contents);
        } catch (IllegalArgumentException e) {
            throw new SnapshotFile.CorruptSnapshotException(file, e.getMessage());
        }
        lock.writeLock().lock();
        try {
            state = loaded;
            setLastAppliedTermIndex(termIndex);
        } finally {
            lock.writeLock().unlock();
        }
        log.info("loaded snapshot at index {} ({} registers)", termIndex.getIndex(), loaded.registerCount());
    }

    private static Message toMessage(byte[] bytes) {
        return Message.valueOf(UnsafeByteOperations.unsafeWrap(bytes));
    }
}
