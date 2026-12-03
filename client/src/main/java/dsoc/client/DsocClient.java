package dsoc.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.MessageLite;
import dsoc.net.protocol.Frame;
import dsoc.net.protocol.FrameDecoder;
import dsoc.net.protocol.FrameFormat;
import dsoc.net.protocol.FrameFormatException;
import dsoc.protocol.client.v1.AcknowledgeHandoffRequest;
import dsoc.protocol.client.v1.AcquireLeaseRequest;
import dsoc.protocol.client.v1.CloseSessionRequest;
import dsoc.protocol.client.v1.ClusterStatusResult;
import dsoc.protocol.client.v1.CompareAndSetRequest;
import dsoc.protocol.client.v1.CreateShardMapRequest;
import dsoc.protocol.client.v1.Error;
import dsoc.protocol.client.v1.GetClusterStatusRequest;
import dsoc.protocol.client.v1.GetOwnerRequest;
import dsoc.protocol.client.v1.GetShardMapRequest;
import dsoc.protocol.client.v1.JoinShardMapRequest;
import dsoc.protocol.client.v1.Hello;
import dsoc.protocol.client.v1.HelloReply;
import dsoc.protocol.client.v1.KeepAliveRequest;
import dsoc.protocol.client.v1.LeaseInfo;
import dsoc.protocol.client.v1.LeaveShardMapRequest;
import dsoc.protocol.client.v1.MembershipResult;
import dsoc.protocol.client.v1.MessageType;
import dsoc.protocol.client.v1.OpenSessionRequest;
import dsoc.protocol.client.v1.ReadRequest;
import dsoc.protocol.client.v1.ReleaseLeaseRequest;
import dsoc.protocol.client.v1.RenewLeaseRequest;
import dsoc.protocol.client.v1.RenewMembershipRequest;
import dsoc.protocol.client.v1.Request;
import dsoc.protocol.client.v1.Response;
import dsoc.protocol.client.v1.ShardMapResult;
import dsoc.protocol.client.v1.WriteRequest;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * A client for a dsoc cluster (ROADMAP M6, ADR-0009).
 *
 * <p><b>Exactly-once commands.</b> The client opens a session on first use and numbers its
 * commands. A command that fails in a way that leaves its outcome open (a timeout, a lost
 * connection, a leader change) is resent with the <em>same</em> sequence number, to the leader if
 * one is known, until it gets an answer or {@link Options#operationTimeout} passes. The cluster
 * applies a given sequence at most once and answers repeats with the first result, so a command
 * that returns normally took effect exactly once. One that throws {@link DsocException} with
 * {@link DsocException#mayHaveBeenApplied()} may have taken effect once, or not at all.
 *
 * <p><b>Reads</b> are linearizable (Ratis ReadIndex) and simply retried.
 *
 * <p><b>Leases</b> (ADR-0010) are commands like any other: an acquire retried after it succeeded
 * returns the same grant. A {@link LeaseGrant} is valid until the send time of the request plus
 * the validity the cluster reported; when a request is retried, the first attempt's send time is
 * used, which is the safe choice.
 *
 * <p><b>Sessions</b> are kept alive by a background thread while idle. If a session expires (for
 * example after a long partition), the next command fails with {@code UNKNOWN_SESSION} and the
 * client opens a new session for the commands after it.
 *
 * <p><b>Threading.</b> Thread-safe, but one operation runs at a time: methods are synchronized,
 * because a session has at most one command outstanding. Use one client per concurrent caller.
 * Blocking I/O; not for use on an event-loop thread.
 */
public final class DsocClient implements AutoCloseable {

    /**
     * Timeouts.
     *
     * @param connectTimeout to establish a TCP connection to one node
     * @param attemptTimeout to wait for one response before trying again (should exceed the
     *     node's own 5 s request timeout)
     * @param operationTimeout to keep retrying one operation
     * @param sessionTimeout requested session timeout; the cluster clamps it to [1 s, 1 h]
     */
    public record Options(Duration connectTimeout, Duration attemptTimeout, Duration operationTimeout, Duration sessionTimeout) {
        public static final Options DEFAULTS =
                new Options(Duration.ofSeconds(1), Duration.ofSeconds(6), Duration.ofSeconds(30), Duration.ofSeconds(30));
    }

    private static final int PROTOCOL_VERSION = 1;
    private static final int MAX_RESPONSE_BYTES = 1024 * 1024;

    private final String clusterId;
    private final TreeMap<Long, InetSocketAddress> nodes;
    private final List<Long> nodeIds;
    private final Options options;
    private final ScheduledExecutorService keepAlive;

    // Guarded by this.
    private Socket socket;
    private InputStream in;
    private OutputStream out;
    private FrameDecoder decoder;
    private long connectedNode;
    private long preferredNode;
    private int rotation;
    private long nextRequestId = 1;
    private long sessionId;
    private long sessionTimeoutMs;
    private long nextSequence;
    private long lastCommandNanos;
    private int attempts;
    private boolean closed;

    /**
     * Creates a client; connects lazily.
     *
     * @param clusterId the cluster's {@code cluster_id}
     * @param nodes every node's client address, by node ID
     */
    public DsocClient(String clusterId, Map<Long, InetSocketAddress> nodes, Options options) {
        if (nodes.isEmpty()) {
            throw new IllegalArgumentException("no nodes");
        }
        this.clusterId = Objects.requireNonNull(clusterId);
        this.nodes = new TreeMap<>(nodes);
        this.nodeIds = new ArrayList<>(this.nodes.keySet());
        this.options = Objects.requireNonNull(options);
        this.keepAlive = Executors.newSingleThreadScheduledExecutor(runnable -> {
            final Thread thread = new Thread(runnable, "dsoc-client-keepalive");
            thread.setDaemon(true);
            return thread;
        });
        final long period = Math.max(100, options.sessionTimeout().toMillis() / 3);
        var _ = keepAlive.scheduleWithFixedDelay(this::keepAliveIfIdle, period, period, TimeUnit.MILLISECONDS);
    }

    // ----------------------------------------------------------------------- operations

    /** Writes {@code value} to register {@code key}; returns its new revision. */
    public synchronized long write(String key, ByteString value) throws DsocException {
        final Response response = command(Request.newBuilder().setWrite(WriteRequest.newBuilder().setKey(key).setValue(value)));
        if (!response.hasWrite()) {
            throw unexpected(response);
        }
        return response.getWrite().getRevision();
    }

    public long write(String key, String value) throws DsocException {
        return write(key, ByteString.copyFromUtf8(value));
    }

    /** Writes {@code value} only if the register's revision is {@code expectedRevision} (0 = absent). */
    public synchronized CompareAndSetResult compareAndSet(String key, long expectedRevision, ByteString value)
            throws DsocException {
        final Response response = command(Request.newBuilder().setCompareAndSet(CompareAndSetRequest.newBuilder()
                .setKey(key)
                .setExpectedRevision(expectedRevision)
                .setValue(value)));
        if (!response.hasCompareAndSet()) {
            throw unexpected(response);
        }
        return new CompareAndSetResult(response.getCompareAndSet().getSucceeded(), response.getCompareAndSet().getRevision());
    }

    /** Reads register {@code key} (linearizable). */
    public synchronized Versioned read(String key) throws DsocException {
        ensureOpen();
        final Response response = call(Request.newBuilder().setRead(ReadRequest.newBuilder().setKey(key)), false);
        if (response.hasError()) {
            throw new DsocException(response.getError().getCode(), response.getError().getMessage(), false);
        }
        if (!response.hasRead()) {
            throw unexpected(response);
        }
        return new Versioned(response.getRead().getFound(), response.getRead().getValue(), response.getRead().getRevision());
    }

    /**
     * Takes a lease on {@code resource} if it is free.
     *
     * @return the grant, or empty if someone else holds the lease
     */
    public synchronized Optional<LeaseGrant> acquireLease(String resource, String owner, Duration duration)
            throws DsocException {
        final long sent = System.nanoTime();
        final Response response = command(Request.newBuilder().setAcquireLease(AcquireLeaseRequest.newBuilder()
                .setResource(resource)
                .setOwner(owner)
                .setDurationMs(duration.toMillis())));
        if (!response.hasAcquireLease()) {
            throw unexpected(response);
        }
        return response.getAcquireLease().getGranted()
                ? Optional.of(grant(response.getAcquireLease().getLease(), sent))
                : Optional.empty();
    }

    /**
     * Extends a lease.
     *
     * @return the renewed grant (same token, new validity), or empty if the lease was lost
     */
    public synchronized Optional<LeaseGrant> renewLease(LeaseGrant lease) throws DsocException {
        final long sent = System.nanoTime();
        final Response response = command(Request.newBuilder().setRenewLease(
                RenewLeaseRequest.newBuilder().setResource(lease.resource()).setToken(lease.token())));
        if (!response.hasRenewLease()) {
            throw unexpected(response);
        }
        return response.getRenewLease().getRenewed()
                ? Optional.of(grant(response.getRenewLease().getLease(), sent))
                : Optional.empty();
    }

    /** Gives up a lease; returns false if it was no longer held. */
    public synchronized boolean releaseLease(LeaseGrant lease) throws DsocException {
        final Response response = command(Request.newBuilder().setReleaseLease(
                ReleaseLeaseRequest.newBuilder().setResource(lease.resource()).setToken(lease.token())));
        if (!response.hasReleaseLease()) {
            throw unexpected(response);
        }
        return response.getReleaseLease().getReleased();
    }

    /** The lease holder on {@code resource} (linearizable), or empty if it is free. */
    public synchronized Optional<LeaseOwner> getOwner(String resource) throws DsocException {
        ensureOpen();
        final Response response = call(Request.newBuilder().setGetOwner(GetOwnerRequest.newBuilder().setResource(resource)), false);
        if (response.hasError()) {
            throw new DsocException(response.getError().getCode(), response.getError().getMessage(), false);
        }
        if (!response.hasOwner()) {
            throw unexpected(response);
        }
        return response.getOwner().getHeld() ? Optional.of(owner(response.getOwner().getLease())) : Optional.empty();
    }

    // ------------------------------------------------------------------- shard maps (M8)

    /** Creates a shard map; a repeat with the same settings returns the existing map. */
    public synchronized ShardMapView createShardMap(String name, int shardCount, int maxConcurrentMoves)
            throws DsocException {
        final Response response = command(Request.newBuilder().setCreateShardMap(CreateShardMapRequest.newBuilder()
                .setName(name).setShardCount(shardCount).setMaxConcurrentMoves(maxConcurrentMoves)));
        if (!response.hasShardMap()) {
            throw unexpected(response);
        }
        return shardMap(response.getShardMap());
    }

    /**
     * Joins {@code map} as {@code member}. Prefer {@link ShardWorker}, which also renews and
     * handles handoffs.
     *
     * @throws DsocException {@code ALREADY_MEMBER} if a membership with this name is still held
     */
    public synchronized MembershipView joinShardMap(String map, String member, Duration duration) throws DsocException {
        final long sent = System.nanoTime();
        final Response response = command(Request.newBuilder().setJoinShardMap(
                JoinShardMapRequest.newBuilder().setMap(map).setMember(member).setDurationMs(duration.toMillis())));
        if (!response.hasMembership()) {
            throw unexpected(response);
        }
        return membership(response.getMembership(), sent);
    }

    /** Renews a membership; empty if it is gone (expired or left). */
    public synchronized Optional<MembershipView> renewMembership(MembershipView membership) throws DsocException {
        final long sent = System.nanoTime();
        final Response response = command(Request.newBuilder().setRenewMembership(RenewMembershipRequest.newBuilder()
                .setMap(membership.map()).setMember(membership.member()).setToken(membership.token())));
        if (!response.hasMembership()) {
            throw unexpected(response);
        }
        return response.getMembership().getMember()
                ? Optional.of(membership(response.getMembership(), sent))
                : Optional.empty();
    }

    /** Leaves the map; returns false if the membership was already gone. */
    public synchronized boolean leaveShardMap(MembershipView membership) throws DsocException {
        final Response response = command(Request.newBuilder().setLeaveShardMap(LeaveShardMapRequest.newBuilder()
                .setMap(membership.map()).setMember(membership.member()).setToken(membership.token())));
        if (!response.hasShardMapChanged()) {
            throw unexpected(response);
        }
        return response.getShardMapChanged().getApplied();
    }

    /** Tells the cluster this member stopped using a handing-off shard. */
    public synchronized boolean acknowledgeHandoff(String map, int shard, long token) throws DsocException {
        final Response response = command(Request.newBuilder().setAcknowledgeHandoff(
                AcknowledgeHandoffRequest.newBuilder().setMap(map).setShard(shard).setToken(token)));
        if (!response.hasShardMapChanged()) {
            throw unexpected(response);
        }
        return response.getShardMapChanged().getApplied();
    }

    /** Reads a shard map (linearizable). */
    public synchronized ShardMapView getShardMap(String map) throws DsocException {
        ensureOpen();
        final Response response = call(Request.newBuilder().setGetShardMap(GetShardMapRequest.newBuilder().setMap(map)), false);
        if (!response.hasShardMap()) {
            throw unexpected(response);
        }
        return shardMap(response.getShardMap());
    }

    /** The connected node's view of the Raft group (not linearizable; for operators). */
    public synchronized ClusterStatusView clusterStatus() throws DsocException {
        ensureOpen();
        final Response response = call(Request.newBuilder().setGetClusterStatus(GetClusterStatusRequest.getDefaultInstance()), false);
        if (!response.hasClusterStatus()) {
            throw unexpected(response);
        }
        final ClusterStatusResult status = response.getClusterStatus();
        final Map<Long, Long> contacts = new LinkedHashMap<>();
        status.getContactsList().forEach(contact -> contacts.put(contact.getNodeId(), contact.getLastContactMs()));
        return new ClusterStatusView(status.getNodeId(), status.getRole(), status.getTerm(), status.getLeaderId(),
                status.getAppliedIndex(), Map.copyOf(contacts));
    }

    private static MembershipView membership(MembershipResult result, long sentNanos) {
        return new MembershipView(
                result.getMap(),
                result.getMemberName(),
                result.getToken(),
                result.getDurationMs(),
                result.getShardCount(),
                sentNanos + TimeUnit.MILLISECONDS.toNanos(result.getValidForMs()),
                result.getShardsList().stream()
                        .map(s -> new MembershipView.Shard(s.getShard(), s.getToken(), s.getHandingOff()))
                        .toList());
    }

    private static ShardMapView shardMap(ShardMapResult result) {
        return new ShardMapView(
                result.getName(),
                result.getShardCount(),
                result.getMaxConcurrentMoves(),
                List.copyOf(result.getMembersList()),
                result.getShardsList().stream()
                        .map(s -> new ShardMapView.Assignment(s.getShard(), ShardMapView.State.valueOf(s.getState().name()),
                                s.getOwner(), s.getToken(), s.getTarget()))
                        .toList(),
                result.getMoves());
    }

    static LeaseOwner owner(LeaseInfo lease) {
        return new LeaseOwner(lease.getResource(), lease.getOwner(), lease.getToken(), lease.getDurationMs());
    }

    private static LeaseGrant grant(LeaseInfo lease, long sentNanos) {
        return new LeaseGrant(lease.getResource(), lease.getOwner(), lease.getToken(), lease.getDurationMs(),
                sentNanos + TimeUnit.MILLISECONDS.toNanos(lease.getValidForMs()));
    }

    /** The current session's ID, or 0 if none is open. */
    public synchronized long sessionId() {
        return sessionId;
    }

    /** The node this client is connected to, or 0. */
    public synchronized long connectedNode() {
        return connectedNode;
    }

    /** Closes the session (best effort) and the connection. */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        keepAlive.shutdownNow();
        if (sessionId != 0 && socket != null) {
            try {
                final Request close = Request.newBuilder()
                        .setRequestId(nextRequestId++)
                        .setSessionId(sessionId)
                        .setSequence(nextSequence++)
                        .setCloseSession(CloseSessionRequest.getDefaultInstance())
                        .build();
                roundTrip(close);
            } catch (IOException | DsocException e) {
                // The session expires on its own.
            }
        }
        disconnect();
        closed = true;
    }

    // ------------------------------------------------------------------------- sessions

    /** Sends a command in the session, opening one first if needed. */
    private Response command(Request.Builder request) throws DsocException {
        ensureOpen();
        ensureSession();
        request.setSessionId(sessionId).setSequence(nextSequence++);
        final Response response = call(request, true);
        lastCommandNanos = System.nanoTime();
        if (!response.hasError()) {
            return response;
        }
        final Error error = response.getError();
        if (error.getCode() == Error.Code.UNKNOWN_SESSION) {
            // Expired or closed: later commands open a new session. If an earlier attempt of this
            // command reached the cluster before the session expired, it may have been applied.
            sessionId = 0;
            throw new DsocException(error.getCode(), error.getMessage(), attempts > 1);
        }
        throw new DsocException(error.getCode(), error.getMessage(), false);
    }

    private void ensureSession() throws DsocException {
        if (sessionId != 0) {
            return;
        }
        // Not idempotent: a retried open may leave an extra session behind, which expires.
        final Response response = call(Request.newBuilder()
                .setOpenSession(OpenSessionRequest.newBuilder().setTimeoutMs(options.sessionTimeout().toMillis())), true);
        if (response.hasError()) {
            throw new DsocException(response.getError().getCode(), response.getError().getMessage(), false);
        }
        if (!response.hasSessionOpened()) {
            throw unexpected(response);
        }
        sessionId = response.getSessionOpened().getSessionId();
        sessionTimeoutMs = response.getSessionOpened().getTimeoutMs();
        nextSequence = 1;
        lastCommandNanos = System.nanoTime();
    }

    private void keepAliveIfIdle() {
        synchronized (this) {
            if (closed || sessionId == 0
                    || System.nanoTime() - lastCommandNanos < TimeUnit.MILLISECONDS.toNanos(sessionTimeoutMs / 3)) {
                return;
            }
            try {
                command(Request.newBuilder().setKeepAlive(KeepAliveRequest.getDefaultInstance()));
            } catch (DsocException | RuntimeException e) {
                // The next operation will find out.
            }
        }
    }

    // -------------------------------------------------------------------------- retries

    /**
     * Sends {@code request} until it gets a response that is not a retryable error, or the
     * operation timeout passes. Retries go to the leader hint if there is one, otherwise to the
     * next node.
     */
    private Response call(Request.Builder request, boolean isCommand) throws DsocException {
        final long deadline = System.nanoTime() + options.operationTimeout().toNanos();
        attempts = 0;
        String lastProblem = "no attempt";
        while (true) {
            attempts++;
            boolean redirected = false;
            try {
                final Response response = roundTrip(request.setRequestId(nextRequestId++).build());
                if (!response.hasError()) {
                    return response;
                }
                final Error error = response.getError();
                switch (error.getCode()) {
                    case NOT_LEADER -> {
                        lastProblem = "node " + connectedNode + " is not the leader";
                        if (error.getLeaderHint() != 0 && nodes.containsKey(error.getLeaderHint())
                                && error.getLeaderHint() != connectedNode) {
                            preferredNode = error.getLeaderHint();
                            disconnect();
                            redirected = true; // Go straight to the leader, without backing off.
                        } else {
                            nextNode();
                        }
                    }
                    case UNAVAILABLE, RESOURCE_EXHAUSTED -> {
                        lastProblem = error.getCode() + ": " + error.getMessage();
                        nextNode();
                    }
                    default -> {
                        return response;
                    }
                }
            } catch (IOException e) {
                lastProblem = (connectedNode == 0 ? "connect" : "node " + connectedNode) + ": " + e;
                nextNode();
            }
            if (System.nanoTime() > deadline) {
                throw new DsocException(Error.Code.UNAVAILABLE,
                        "gave up after " + attempts + " attempts; last: " + lastProblem, isCommand);
            }
            try {
                if (!redirected) {
                    Thread.sleep(Math.min(1_000, 50L * attempts));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new DsocException(Error.Code.UNAVAILABLE, "interrupted", isCommand);
            }
        }
    }

    /** Forgets the current connection and leader hint; the next attempt tries another node. */
    private void nextNode() {
        disconnect();
        preferredNode = 0;
        rotation++;
    }

    // -------------------------------------------------------------------------- transport

    private Response roundTrip(Request request) throws IOException, DsocException {
        connect();
        writeFrame(MessageType.REQUEST, request);
        while (true) {
            final Frame frame = readFrame();
            if (frame.type() != MessageType.RESPONSE_VALUE) {
                throw new IOException("unexpected message type " + frame.type());
            }
            final Response response = Response.parseFrom(frame.payload());
            if (response.getRequestId() == request.getRequestId()) {
                return response;
            }
            // A late answer to an earlier attempt on this connection: skip it.
        }
    }

    private void connect() throws IOException, DsocException {
        if (socket != null) {
            return;
        }
        final long target = preferredNode != 0 ? preferredNode : nodeIds.get(Math.floorMod(rotation, nodeIds.size()));
        final Socket candidate = new Socket();
        try {
            candidate.connect(nodes.get(target), (int) options.connectTimeout().toMillis());
            candidate.setSoTimeout((int) options.attemptTimeout().toMillis());
            candidate.setTcpNoDelay(true);
            socket = candidate;
            in = candidate.getInputStream();
            out = candidate.getOutputStream();
            decoder = new FrameDecoder(MAX_RESPONSE_BYTES);
            connectedNode = target;
            writeFrame(MessageType.HELLO, Hello.newBuilder().setProtocolVersion(PROTOCOL_VERSION).setClusterId(clusterId).build());
            final Frame frame = readFrame();
            if (frame.type() != MessageType.HELLO_REPLY_VALUE) {
                throw new IOException("expected a handshake reply, got message type " + frame.type());
            }
            final HelloReply reply = HelloReply.parseFrom(frame.payload());
            if (reply.hasError()) {
                disconnect();
                // Wrong cluster or version: a configuration problem, not worth retrying.
                throw new DsocException(reply.getError().getCode(), reply.getError().getMessage(), false);
            }
            if (reply.getWelcome().getNodeId() != target) {
                disconnect();
                throw new DsocException(Error.Code.BAD_REQUEST,
                        "address of node " + target + " reached node " + reply.getWelcome().getNodeId(), false);
            }
        } catch (IOException | RuntimeException e) {
            disconnect();
            closeQuietly(candidate);
            throw e;
        }
    }

    private void writeFrame(MessageType type, MessageLite message) throws IOException {
        final byte[] payload = message.toByteArray();
        final byte[] frame = new byte[FrameFormat.HEADER_SIZE + payload.length];
        FrameFormat.encodeHeader(frame, 0, type.getNumber(), payload.length);
        System.arraycopy(payload, 0, frame, FrameFormat.HEADER_SIZE, payload.length);
        out.write(frame);
        out.flush();
    }

    private Frame readFrame() throws IOException {
        final byte[] buffer = new byte[8192];
        while (true) {
            final Frame frame;
            try {
                frame = decoder.next();
            } catch (FrameFormatException e) {
                throw new IOException("malformed frame from node " + connectedNode, e);
            }
            if (frame != null) {
                return frame;
            }
            final int read = in.read(buffer);
            if (read < 0) {
                throw new EOFException("node " + connectedNode + " closed the connection");
            }
            decoder.append(buffer, 0, read);
        }
    }

    private void disconnect() {
        if (socket != null) {
            closeQuietly(socket);
        }
        socket = null;
        in = null;
        out = null;
        decoder = null;
        connectedNode = 0;
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("client is closed");
        }
    }

    private static DsocException unexpected(Response response) {
        if (response.hasError()) {
            return new DsocException(response.getError().getCode(), response.getError().getMessage(), false);
        }
        return new DsocException(Error.Code.BAD_REQUEST, "unexpected response: " + response.getResultCase(), false);
    }

    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException e) {
            // Nothing to do.
        }
    }
}
