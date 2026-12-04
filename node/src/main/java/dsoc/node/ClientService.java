package dsoc.node;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import dsoc.consensus.ConsensusServer;
import dsoc.consensus.CoordinationStateMachine;
import dsoc.consensus.state.CoordinationState;
import dsoc.core.config.NodeConfig;
import dsoc.core.logging.Logger;
import dsoc.net.connection.CloseReason;
import dsoc.net.connection.Connection;
import dsoc.net.connection.ConnectionOptions;
import dsoc.net.connection.SendResult;
import dsoc.net.io.EventLoop;
import dsoc.net.protocol.Frame;
import dsoc.net.tcp.TcpListener;
import dsoc.observability.Metrics;
import dsoc.protocol.client.v1.AckResult;
import dsoc.protocol.client.v1.AcquireLeaseResult;
import dsoc.protocol.client.v1.ClusterStatusResult;
import dsoc.protocol.client.v1.CompareAndSetResult;
import dsoc.protocol.client.v1.Error;
import dsoc.protocol.client.v1.Hello;
import dsoc.protocol.client.v1.HelloReply;
import dsoc.protocol.client.v1.LeaseInfo;
import dsoc.protocol.client.v1.MembershipResult;
import dsoc.protocol.client.v1.MessageType;
import dsoc.protocol.client.v1.OwnedShard;
import dsoc.protocol.client.v1.OwnerResult;
import dsoc.protocol.client.v1.PeerContact;
import dsoc.protocol.client.v1.ReadResult;
import dsoc.protocol.client.v1.ReleaseLeaseResult;
import dsoc.protocol.client.v1.RenewLeaseResult;
import dsoc.protocol.client.v1.Request;
import dsoc.protocol.client.v1.Response;
import dsoc.protocol.client.v1.SessionOpenedResult;
import dsoc.protocol.client.v1.ShardInfo;
import dsoc.protocol.client.v1.ShardMapChangedResult;
import dsoc.protocol.client.v1.ShardMapResult;
import dsoc.protocol.client.v1.WatchEvent;
import dsoc.protocol.client.v1.Welcome;
import dsoc.protocol.client.v1.WriteResult;
import dsoc.protocol.statemachine.v1.AcknowledgeHandoff;
import dsoc.protocol.statemachine.v1.AcquireLease;
import dsoc.protocol.statemachine.v1.CloseSession;
import dsoc.protocol.statemachine.v1.Command;
import dsoc.protocol.statemachine.v1.CommandResult;
import dsoc.protocol.statemachine.v1.CreateShardMap;
import dsoc.protocol.statemachine.v1.GetOwner;
import dsoc.protocol.statemachine.v1.GetShardMap;
import dsoc.protocol.statemachine.v1.JoinShardMap;
import dsoc.protocol.statemachine.v1.KeepAlive;
import dsoc.protocol.statemachine.v1.Lease;
import dsoc.protocol.statemachine.v1.LeaveShardMap;
import dsoc.protocol.statemachine.v1.Membership;
import dsoc.protocol.statemachine.v1.OpenSession;
import dsoc.protocol.statemachine.v1.Query;
import dsoc.protocol.statemachine.v1.QueryResult;
import dsoc.protocol.statemachine.v1.RegisterCompareAndSet;
import dsoc.protocol.statemachine.v1.RegisterRead;
import dsoc.protocol.statemachine.v1.RegisterValue;
import dsoc.protocol.statemachine.v1.RegisterWrite;
import dsoc.protocol.statemachine.v1.Rejection;
import dsoc.protocol.statemachine.v1.ReleaseLease;
import dsoc.protocol.statemachine.v1.RenewLease;
import dsoc.protocol.statemachine.v1.RenewMembership;
import dsoc.protocol.statemachine.v1.ShardAssignment;
import dsoc.protocol.statemachine.v1.ShardMapState;
import dsoc.protocol.statemachine.v1.SessionRef;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.exceptions.NotLeaderException;
import org.apache.ratis.thirdparty.com.google.protobuf.UnsafeByteOperations;

/**
 * Serves the client protocol ({@code dsoc/client/v1/client.proto}, ADR-0009) on {@code
 * client_listen}, over the M2 networking layer.
 *
 * <p>Each request is translated into a state-machine command (through the Raft log) or a
 * linearizable read and submitted to this node's Raft member. Requests are not forwarded: if this
 * node is not the leader, the response is {@code NOT_LEADER} with the leader's node ID, and the
 * client reconnects there. Commands are stamped with this node's wall-clock time, which the state
 * machine uses only to expire idle sessions.
 *
 * <p><b>Leases</b> (ADR-0010): grants and renewals tell the client how long it may act as owner,
 * {@link #validForMs} — shorter than the lease by a margin for clock-rate drift. Ownership watches
 * are served from this node's applied state: the state machine reports every lease change, which
 * is pushed to the connection's watches; every {@link #WATCH_REFRESH} the current state is sent
 * again, which also tells clients the node is alive.
 *
 * <p><b>Metrics</b> (ROADMAP M10): {@code dsoc_client_request_seconds{op}} from receiving a request
 * to sending its response, {@code dsoc_raft_request_seconds{kind}} for the part spent waiting for
 * Ratis (commit or read index plus apply), and {@code dsoc_client_requests_total{op,result}}. The
 * difference between the first two is this node's own overhead (decoding, the event loop).
 *
 * <p><b>Threading.</b> One event-loop thread owns the listener and every connection. Ratis
 * completes requests on its own threads; completions are posted back to the loop, which sends the
 * response if the connection is still open. Nothing on the loop thread blocks.
 */
final class ClientService implements AutoCloseable {

    /** Protocol versions this node speaks. */
    static final int PROTOCOL_VERSION = 1;
    /** A request not answered by Ratis in this time gets {@code UNAVAILABLE}. */
    static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);
    /** Requests in flight per connection before new ones get {@code RESOURCE_EXHAUSTED}. */
    static final int MAX_IN_FLIGHT = 1024;
    static final long DEFAULT_SESSION_TIMEOUT_MS = 30_000;
    /** How often watches are re-sent the current owner. */
    static final Duration WATCH_REFRESH = Duration.ofSeconds(2);
    /** Watches per connection before new ones get {@code RESOURCE_EXHAUSTED}. */
    static final int MAX_WATCHES = 1024;
    private static final ConnectionOptions OPTIONS = ConnectionOptions.DEFAULTS
            .withMaxFramePayload(1024 * 1024)
            .withMaxOutboundBytes(16 * 1024 * 1024);

    private final NodeConfig config;
    private final ConsensusServer consensus;
    private final CoordinationStateMachine stateMachine;
    private final Logger log;
    private final EventLoop loop;
    private final TcpListener listener;
    private final IdentityHashMap<Connection, ClientConnection> connections = new IdentityHashMap<>(); // Loop thread.
    private final HashMap<String, List<Watch>> watches = new HashMap<>(); // Loop thread.
    private final Thread thread;
    private final Metrics metrics;
    private final EnumMap<Request.OpCase, Metrics.Histogram> requestSeconds = new EnumMap<>(Request.OpCase.class);
    private final Metrics.Histogram raftCommandSeconds;
    private final Metrics.Histogram raftReadSeconds;
    private final AtomicInteger connectionCount = new AtomicInteger();
    private final EnumMap<Request.OpCase, HashMap<String, Metrics.Counter>> resultCounters =
            new EnumMap<>(Request.OpCase.class); // Loop thread.

    /** Per-connection state. Loop thread only. */
    private static final class ClientConnection {
        boolean welcomed;
        int inFlight;
        final List<Watch> watches = new ArrayList<>();
        EventLoop.Timer refresh;
    }

    /** One watch_ownership request. */
    private record Watch(Connection connection, long requestId, String resource) {}

    private ClientService(
            NodeConfig config,
            ConsensusServer consensus,
            CoordinationStateMachine stateMachine,
            Metrics metrics,
            Logger log,
            EventLoop loop) {
        this.metrics = metrics;
        for (final Request.OpCase op : Request.OpCase.values()) {
            requestSeconds.put(op, metrics.histogram("dsoc_client_request_seconds",
                    "Client request latency on the node, from receipt to response", Map.of("op", opName(op))));
        }
        this.raftCommandSeconds = metrics.histogram("dsoc_raft_request_seconds",
                "Time waiting for Ratis: commit and apply (command) or read index (read)", Map.of("kind", "command"));
        this.raftReadSeconds = metrics.histogram("dsoc_raft_request_seconds",
                "Time waiting for Ratis: commit and apply (command) or read index (read)", Map.of("kind", "read"));
        metrics.gauge("dsoc_client_connections", "Open client connections", Map.of(), connectionCount::get);
        this.config = config;
        this.consensus = consensus;
        this.stateMachine = stateMachine;
        this.log = log;
        this.loop = loop;
        this.listener = new TcpListener(loop, log);
        this.thread = Thread.ofPlatform().name("dsoc-client-loop").unstarted(loop::run);
    }

    /** Binds {@code client_listen} and starts serving, without metrics. */
    static ClientService start(
            NodeConfig config, ConsensusServer consensus, CoordinationStateMachine stateMachine, Logger log)
            throws IOException {
        return start(config, consensus, stateMachine, Metrics.NOOP, log);
    }

    /** Binds {@code client_listen} and starts serving. */
    static ClientService start(
            NodeConfig config, ConsensusServer consensus, CoordinationStateMachine stateMachine, Metrics metrics, Logger log)
            throws IOException {
        final EventLoop loop = new EventLoop(log.child("loop"));
        final ClientService service = new ClientService(config, consensus, stateMachine, metrics, log, loop);
        try {
            // The loop is not running yet, so this thread may use loop-owned objects.
            final InetSocketAddress address =
                    new InetSocketAddress(config.clientListen().host(), config.clientListen().port());
            service.listener.listen(address, service::onAccept);
        } catch (IOException | RuntimeException e) {
            loop.close();
            throw e;
        }
        stateMachine.setLeaseListener(
                (resource, lease, index) -> loop.post(() -> service.leaseChanged(resource, lease, index)));
        service.thread.start();
        log.info("serving clients on {}", service.listener.localAddress().map(Object::toString).orElse("?"));
        return service;
    }

    /** Stops listening, closes every connection and stops the loop thread. */
    @Override
    public void close() {
        loop.post(() -> {
            listener.close();
            new ArrayList<>(connections.keySet()).forEach(Connection::close);
            connections.clear();
            loop.stop();
        });
        try {
            thread.join(TimeUnit.SECONDS.toMillis(10));
            loop.close();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException e) {
            log.warn("error closing the client event loop: {}", e);
        }
    }

    Optional<InetSocketAddress> address() {
        return listener.localAddress();
    }

    // ------------------------------------------------------------ connections (loop thread)

    private void onAccept(SocketChannel channel) {
        final Connection connection = Connection.open(
                loop, channel, OPTIONS, new Connection.Callbacks(this::onFrame, this::onClose), log);
        if (connection.isOpen()) {
            connections.put(connection, new ClientConnection());
            connectionCount.incrementAndGet();
        }
    }

    private void onClose(Connection connection, CloseReason reason, Throwable cause) {
        final ClientConnection state = connections.remove(connection);
        if (state == null) {
            return;
        }
        connectionCount.decrementAndGet();
        for (final Watch watch : state.watches) {
            final List<Watch> onResource = watches.get(watch.resource());
            if (onResource != null) {
                onResource.remove(watch);
                if (onResource.isEmpty()) {
                    watches.remove(watch.resource());
                }
            }
        }
        if (state.refresh != null) {
            state.refresh.cancel();
        }
    }

    private void onFrame(Connection connection, Frame frame) {
        final ClientConnection state = connections.get(connection);
        if (state == null) {
            return;
        }
        try {
            if (!state.welcomed) {
                handshake(connection, state, frame);
            } else if (frame.type() == MessageType.REQUEST_VALUE) {
                request(connection, state, Request.parseFrom(frame.payload()));
            } else {
                log.debug("closing {}: unexpected message type {}", connection.peer(), frame.type());
                connection.close();
            }
        } catch (InvalidProtocolBufferException e) {
            log.debug("closing {}: undecodable message: {}", connection.peer(), e.getMessage());
            connection.close();
        }
    }

    private void handshake(Connection connection, ClientConnection state, Frame frame)
            throws InvalidProtocolBufferException {
        if (frame.type() != MessageType.HELLO_VALUE) {
            connection.close();
            return;
        }
        final Hello hello = Hello.parseFrom(frame.payload());
        final Error error;
        if (hello.getProtocolVersion() != PROTOCOL_VERSION) {
            error = error(Error.Code.UNSUPPORTED_VERSION, "this node speaks protocol version " + PROTOCOL_VERSION);
        } else if (!hello.getClusterId().equals(config.clusterId())) {
            error = error(Error.Code.WRONG_CLUSTER, "this node belongs to cluster " + config.clusterId());
        } else {
            error = null;
        }
        if (error != null) {
            // The reply is small and normally written at once; close() discards anything still queued.
            send(connection, MessageType.HELLO_REPLY, HelloReply.newBuilder().setError(error).build());
            connection.close();
            return;
        }
        state.welcomed = true;
        send(connection, MessageType.HELLO_REPLY, HelloReply.newBuilder()
                .setWelcome(Welcome.newBuilder().setProtocolVersion(PROTOCOL_VERSION).setNodeId(config.nodeId()))
                .build());
    }

    private void request(Connection connection, ClientConnection state, Request request) {
        if (request.getOpCase() == Request.OpCase.WATCH_OWNERSHIP) {
            watch(connection, state, request);
            return;
        }
        final long received = System.nanoTime();
        if (state.inFlight >= MAX_IN_FLIGHT) {
            respondTimed(connection, request, failure(Error.Code.RESOURCE_EXHAUSTED, "too many requests in flight"), received);
            return;
        }
        final CompletableFuture<Response.Builder> response;
        try {
            response = dispatch(request);
        } catch (IllegalArgumentException e) {
            respondTimed(connection, request, failure(Error.Code.INVALID_ARGUMENT, e.getMessage()), received);
            return;
        }
        state.inFlight++;
        // The callback only posts to the loop and cannot fail, so the returned future is not needed.
        var _ = response.orTimeout(REQUEST_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).whenComplete((result, failure) -> {
            final Response.Builder answer = failure == null
                    ? result
                    : failure(Error.Code.UNAVAILABLE, "no answer: " + failure.getClass().getSimpleName());
            loop.post(() -> {
                state.inFlight--;
                if (connection.isOpen()) {
                    respondTimed(connection, request, answer, received);
                }
            });
        });
    }

    /** Responds, and records the request's latency and result. */
    private void respondTimed(Connection connection, Request request, Response.Builder response, long receivedNanos) {
        respond(connection, request, response);
        final Request.OpCase op = request.getOpCase();
        requestSeconds.get(op).observeNanos(System.nanoTime() - receivedNanos);
        final String result = response.hasError() ? response.getError().getCode().name().toLowerCase(java.util.Locale.ROOT) : "ok";
        // Cached per (op, result) on the loop thread: no registry lookup per request.
        resultCounters.computeIfAbsent(op, o -> new HashMap<>())
                .computeIfAbsent(result, r -> metrics.counter("dsoc_client_requests_total",
                        "Client requests by operation and result", Map.of("op", opName(op), "result", r)))
                .inc();
    }

    private static String opName(Request.OpCase op) {
        return op.name().toLowerCase(java.util.Locale.ROOT);
    }

    /** Submits to Ratis and records how long Ratis took. */
    private CompletableFuture<RaftClientReply> submit(Message message, boolean readOnly) {
        final long started = System.nanoTime();
        final Metrics.Histogram histogram = readOnly ? raftReadSeconds : raftCommandSeconds;
        return consensus.submit(message, readOnly).whenComplete((reply, failure) -> histogram.observeNanos(System.nanoTime() - started));
    }

    // --------------------------------------------------------------- watches (loop thread)

    private void watch(Connection connection, ClientConnection state, Request request) {
        final String resource = request.getWatchOwnership().getResource();
        if (resource.isEmpty() || state.watches.size() >= MAX_WATCHES) {
            respond(connection, request, failure(
                    resource.isEmpty() ? Error.Code.INVALID_ARGUMENT : Error.Code.RESOURCE_EXHAUSTED,
                    resource.isEmpty() ? "resource must not be empty" : "too many watches"));
            return;
        }
        final Watch watch = new Watch(connection, request.getRequestId(), resource);
        state.watches.add(watch);
        watches.computeIfAbsent(resource, r -> new ArrayList<>()).add(watch);
        // Registered first, then read: a change applied after the read still arrives as an event.
        respond(connection, request, Response.newBuilder().setOwner(localOwner(resource)));
        if (state.refresh == null) {
            scheduleRefresh(connection, state);
        }
    }

    private void scheduleRefresh(Connection connection, ClientConnection state) {
        state.refresh = loop.runAfter(WATCH_REFRESH, () -> {
            if (!connection.isOpen()) {
                return;
            }
            for (final Watch watch : state.watches) {
                send(connection, MessageType.WATCH_EVENT, WatchEvent.newBuilder()
                        .setRequestId(watch.requestId())
                        .setOwner(localOwner(watch.resource()))
                        .build());
            }
            scheduleRefresh(connection, state);
        });
    }

    private void leaseChanged(String resource, Optional<Lease> lease, long index) {
        final List<Watch> onResource = watches.get(resource);
        if (onResource == null) {
            return;
        }
        final OwnerResult owner = ownerResult(lease, index);
        for (final Watch watch : List.copyOf(onResource)) {
            if (watch.connection().isOpen()) {
                send(watch.connection(), MessageType.WATCH_EVENT,
                        WatchEvent.newBuilder().setRequestId(watch.requestId()).setOwner(owner).build());
            }
        }
    }

    private OwnerResult localOwner(String resource) {
        final CoordinationStateMachine.LocalOwner local = stateMachine.localOwner(resource);
        return ownerResult(local.lease(), local.asOfIndex());
    }

    private static OwnerResult ownerResult(Optional<Lease> lease, long asOfIndex) {
        final OwnerResult.Builder owner = OwnerResult.newBuilder().setHeld(lease.isPresent()).setAsOfIndex(asOfIndex);
        lease.ifPresent(l -> owner.setLease(leaseInfo(l, false)));
        return owner.build();
    }

    // ------------------------------------------------------------------------- responses

    private void respond(Connection connection, Request request, Response.Builder response) {
        send(connection, MessageType.RESPONSE, response.setRequestId(request.getRequestId()).build());
    }

    private void send(Connection connection, MessageType type, MessageLite message) {
        if (connection.send(type.getNumber(), message.toByteArray()) != SendResult.QUEUED) {
            // A client that does not read its responses is disconnected.
            connection.close();
        }
    }

    // ------------------------------------------------------------------ requests (any thread)

    /**
     * Turns a request into a command or read, submits it, and maps the reply. Runs on the loop
     * thread; the returned future completes on a Ratis thread.
     *
     * @throws IllegalArgumentException for requests that are invalid before reaching the log
     */
    private CompletableFuture<Response.Builder> dispatch(Request request) {
        final long now = System.currentTimeMillis();
        return switch (request.getOpCase()) {
            case READ -> submit(message(Query.newBuilder()
                            .setRegisterRead(RegisterRead.newBuilder().setKey(request.getRead().getKey()))
                            .build()), true)
                    .thenApply(ClientService::readResponse);
            case OPEN_SESSION -> {
                final long requested = request.getOpenSession().getTimeoutMs();
                final long timeout = Math.clamp(requested == 0 ? DEFAULT_SESSION_TIMEOUT_MS : requested,
                        CoordinationState.MIN_SESSION_TIMEOUT_MS, CoordinationState.MAX_SESSION_TIMEOUT_MS);
                yield command(Command.newBuilder()
                        .setOpenSession(OpenSession.newBuilder().setTimeoutMs(timeout))
                        .setSubmitTimeMs(now));
            }
            case KEEP_ALIVE -> command(inSession(request, now).setKeepAlive(KeepAlive.getDefaultInstance()));
            case CLOSE_SESSION -> command(inSession(request, now).setCloseSession(CloseSession.getDefaultInstance()));
            case WRITE -> command(inSession(request, now).setRegisterWrite(RegisterWrite.newBuilder()
                    .setKey(request.getWrite().getKey())
                    .setValue(request.getWrite().getValue())));
            case COMPARE_AND_SET -> command(inSession(request, now).setRegisterCompareAndSet(
                    RegisterCompareAndSet.newBuilder()
                            .setKey(request.getCompareAndSet().getKey())
                            .setExpectedRevision(request.getCompareAndSet().getExpectedRevision())
                            .setValue(request.getCompareAndSet().getValue())));
            case ACQUIRE_LEASE -> command(inSession(request, now).setAcquireLease(AcquireLease.newBuilder()
                    .setResource(request.getAcquireLease().getResource())
                    .setOwner(request.getAcquireLease().getOwner())
                    .setDurationMs(request.getAcquireLease().getDurationMs())));
            case RENEW_LEASE -> command(inSession(request, now).setRenewLease(RenewLease.newBuilder()
                    .setResource(request.getRenewLease().getResource())
                    .setToken(request.getRenewLease().getToken())));
            case RELEASE_LEASE -> command(inSession(request, now).setReleaseLease(ReleaseLease.newBuilder()
                    .setResource(request.getReleaseLease().getResource())
                    .setToken(request.getReleaseLease().getToken())));
            case GET_OWNER -> submit(message(Query.newBuilder()
                            .setGetOwner(GetOwner.newBuilder().setResource(request.getGetOwner().getResource()))
                            .build()), true)
                    .thenApply(ClientService::readResponse);
            case CREATE_SHARD_MAP -> command(inSession(request, now).setCreateShardMap(CreateShardMap.newBuilder()
                    .setName(request.getCreateShardMap().getName())
                    .setShardCount(request.getCreateShardMap().getShardCount())
                    .setMaxConcurrentMoves(request.getCreateShardMap().getMaxConcurrentMoves())));
            case JOIN_SHARD_MAP -> command(inSession(request, now).setJoinShardMap(JoinShardMap.newBuilder()
                    .setMap(request.getJoinShardMap().getMap())
                    .setMember(request.getJoinShardMap().getMember())
                    .setDurationMs(request.getJoinShardMap().getDurationMs())));
            case RENEW_MEMBERSHIP -> command(inSession(request, now).setRenewMembership(RenewMembership.newBuilder()
                    .setMap(request.getRenewMembership().getMap())
                    .setMember(request.getRenewMembership().getMember())
                    .setToken(request.getRenewMembership().getToken())));
            case LEAVE_SHARD_MAP -> command(inSession(request, now).setLeaveShardMap(LeaveShardMap.newBuilder()
                    .setMap(request.getLeaveShardMap().getMap())
                    .setMember(request.getLeaveShardMap().getMember())
                    .setToken(request.getLeaveShardMap().getToken())));
            case ACKNOWLEDGE_HANDOFF -> command(inSession(request, now).setAcknowledgeHandoff(AcknowledgeHandoff.newBuilder()
                    .setMap(request.getAcknowledgeHandoff().getMap())
                    .setShard(request.getAcknowledgeHandoff().getShard())
                    .setToken(request.getAcknowledgeHandoff().getToken())));
            case GET_SHARD_MAP -> submit(message(Query.newBuilder()
                            .setGetShardMap(GetShardMap.newBuilder().setMap(request.getGetShardMap().getMap()))
                            .build()), true)
                    .thenApply(ClientService::readResponse);
            case GET_CLUSTER_STATUS -> CompletableFuture.completedFuture(clusterStatus());
            case WATCH_OWNERSHIP -> throw new IllegalStateException("watches are handled on the loop");
            case OP_NOT_SET -> CompletableFuture.completedFuture(failure(Error.Code.BAD_REQUEST, "no operation"));
        };
    }

    private static Command.Builder inSession(Request request, long now) {
        if (request.getSessionId() == 0 || request.getSequence() == 0) {
            throw new IllegalArgumentException("this operation needs a session ID and a sequence number");
        }
        return Command.newBuilder()
                .setSession(SessionRef.newBuilder().setSessionId(request.getSessionId()).setSequence(request.getSequence()))
                .setSubmitTimeMs(now);
    }

    private CompletableFuture<Response.Builder> command(Command.Builder command) {
        final Command.KindCase kind = command.getKindCase();
        return submit(message(command.build()), false).thenApply(reply -> commandResponse(reply, kind));
    }

    /**
     * How long a client may act as owner after sending an acquire or renew: the lease duration
     * minus a margin for clock-rate drift between the client and the leader (1 % each way, so 2 %)
     * and for scheduling delays (100 ms). See ADR-0010.
     */
    static long validForMs(long durationMs) {
        return Math.max(0, durationMs - durationMs / 50 - 100);
    }

    private static LeaseInfo leaseInfo(Lease lease, boolean withValidity) {
        final LeaseInfo.Builder info = LeaseInfo.newBuilder()
                .setResource(lease.getResource())
                .setOwner(lease.getOwner())
                .setToken(lease.getToken())
                .setDurationMs(lease.getDurationMs());
        if (withValidity) {
            info.setValidForMs(validForMs(lease.getDurationMs()));
        }
        return info.build();
    }

    private static Message message(MessageLite message) {
        return Message.valueOf(UnsafeByteOperations.unsafeWrap(message.toByteArray()));
    }

    private static Response.Builder commandResponse(RaftClientReply reply, Command.KindCase kind) {
        if (!reply.isSuccess()) {
            return replyFailure(reply);
        }
        final CommandResult result;
        try {
            result = CommandResult.parseFrom(reply.getMessage().getContent().asReadOnlyByteBuffer());
        } catch (InvalidProtocolBufferException e) {
            return failure(Error.Code.UNAVAILABLE, "undecodable state-machine result");
        }
        return switch (result.getKindCase()) {
            case REGISTER_WRITTEN -> {
                // The same state-machine result answers writes and successful compare-and-sets.
                final long revision = result.getRegisterWritten().getRevision();
                yield kind == Command.KindCase.REGISTER_COMPARE_AND_SET
                        ? Response.newBuilder().setCompareAndSet(
                                CompareAndSetResult.newBuilder().setSucceeded(true).setRevision(revision))
                        : Response.newBuilder().setWrite(WriteResult.newBuilder().setRevision(revision));
            }
            case SESSION_OPENED -> Response.newBuilder().setSessionOpened(SessionOpenedResult.newBuilder()
                    .setSessionId(result.getSessionOpened().getSessionId())
                    .setTimeoutMs(result.getSessionOpened().getTimeoutMs()));
            case SESSION_ACK -> Response.newBuilder().setAck(AckResult.getDefaultInstance());
            case LEASE -> kind == Command.KindCase.RENEW_LEASE
                    ? Response.newBuilder().setRenewLease(
                            RenewLeaseResult.newBuilder().setRenewed(true).setLease(leaseInfo(result.getLease(), true)))
                    : Response.newBuilder().setAcquireLease(
                            AcquireLeaseResult.newBuilder().setGranted(true).setLease(leaseInfo(result.getLease(), true)));
            case LEASE_ENDED -> Response.newBuilder().setReleaseLease(
                    ReleaseLeaseResult.newBuilder().setReleased(result.getLeaseEnded().getEnded()));
            case SHARD_MAP -> Response.newBuilder().setShardMap(shardMapResult(result.getShardMap()));
            case MEMBERSHIP -> Response.newBuilder().setMembership(membershipResult(result.getMembership()));
            case SHARD_MAP_CHANGED -> Response.newBuilder().setShardMapChanged(
                    ShardMapChangedResult.newBuilder().setApplied(result.getShardMapChanged().getApplied()));
            case REJECTION -> {
                final Rejection.Code code = result.getRejection().getCode();
                if (kind == Command.KindCase.JOIN_SHARD_MAP && code == Rejection.Code.LEASE_HELD) {
                    yield failure(Error.Code.ALREADY_MEMBER, result.getRejection().getMessage());
                }
                if (kind == Command.KindCase.RENEW_MEMBERSHIP && code == Rejection.Code.LEASE_NOT_HELD) {
                    yield Response.newBuilder().setMembership(MembershipResult.newBuilder().setMember(false));
                }
                yield rejection(result.getRejection());
            }
            case KIND_NOT_SET -> failure(Error.Code.UNAVAILABLE, "empty state-machine result");
        };
    }

    private static Response.Builder readResponse(RaftClientReply reply) {
        if (!reply.isSuccess()) {
            return replyFailure(reply);
        }
        final QueryResult result;
        try {
            result = QueryResult.parseFrom(reply.getMessage().getContent().asReadOnlyByteBuffer());
        } catch (InvalidProtocolBufferException e) {
            return failure(Error.Code.UNAVAILABLE, "undecodable query result");
        }
        if (result.hasRejection()) {
            return rejection(result.getRejection());
        }
        if (result.hasShardMap()) {
            return Response.newBuilder().setShardMap(shardMapResult(result.getShardMap()));
        }
        if (result.hasOwner()) {
            return Response.newBuilder().setOwner(ownerResult(
                    result.getOwner().getHeld() ? Optional.of(result.getOwner().getLease()) : Optional.empty(),
                    0)); // A linearizable read: no single node's applied index applies.
        }
        final RegisterValue value = result.getRegisterValue();
        return Response.newBuilder().setRead(ReadResult.newBuilder()
                .setFound(value.getFound())
                .setValue(value.getValue())
                .setRevision(value.getRevision()));
    }

    private static Response.Builder rejection(Rejection rejection) {
        return switch (rejection.getCode()) {
            case REVISION_MISMATCH -> Response.newBuilder().setCompareAndSet(
                    CompareAndSetResult.newBuilder().setSucceeded(false).setRevision(rejection.getCurrentRevision()));
            case UNKNOWN_SESSION -> failure(Error.Code.UNKNOWN_SESSION, rejection.getMessage());
            case STALE_SEQUENCE -> failure(Error.Code.STALE_SEQUENCE, rejection.getMessage());
            case INVALID_ARGUMENT -> failure(Error.Code.INVALID_ARGUMENT, rejection.getMessage());
            case RESOURCE_EXHAUSTED -> failure(Error.Code.RESOURCE_EXHAUSTED, rejection.getMessage());
            case LEASE_HELD -> Response.newBuilder().setAcquireLease(
                    AcquireLeaseResult.newBuilder().setGranted(false).setLease(leaseInfo(rejection.getHolder(), false)));
            case LEASE_NOT_HELD -> Response.newBuilder().setRenewLease(RenewLeaseResult.newBuilder().setRenewed(false));
            case UNKNOWN_SHARD_MAP -> failure(Error.Code.UNKNOWN_SHARD_MAP, rejection.getMessage());
            case SHARD_MAP_EXISTS -> failure(Error.Code.SHARD_MAP_EXISTS, rejection.getMessage());
            case MALFORMED, CODE_UNSPECIFIED, UNRECOGNIZED -> failure(Error.Code.BAD_REQUEST, rejection.getMessage());
        };
    }

    private static ShardMapResult shardMapResult(ShardMapState map) {
        final ShardMapResult.Builder result = ShardMapResult.newBuilder()
                .setName(map.getName())
                .setShardCount(map.getShardCount())
                .setMaxConcurrentMoves(map.getMaxConcurrentMoves())
                .setMoves(map.getMoves());
        map.getMembersList().forEach(member -> result.addMembers(member.getMember()));
        for (final ShardAssignment shard : map.getShardsList()) {
            result.addShards(ShardInfo.newBuilder()
                    .setShard(shard.getShard())
                    .setStateValue(shard.getStateValue())
                    .setOwner(shard.getOwner())
                    .setToken(shard.getToken())
                    .setTarget(shard.getTarget()));
        }
        return result.build();
    }

    private static MembershipResult membershipResult(Membership membership) {
        final MembershipResult.Builder result = MembershipResult.newBuilder()
                .setMember(true)
                .setMap(membership.getMap())
                .setMemberName(membership.getMember().getMember())
                .setToken(membership.getMember().getToken())
                .setDurationMs(membership.getMember().getDurationMs())
                .setValidForMs(validForMs(membership.getMember().getDurationMs()))
                .setShardCount(membership.getShardCount());
        for (final ShardAssignment shard : membership.getShardsList()) {
            result.addShards(OwnedShard.newBuilder()
                    .setShard(shard.getShard())
                    .setToken(shard.getToken())
                    .setHandingOff(shard.getState() == ShardAssignment.State.HANDING_OFF));
        }
        return result.build();
    }

    /** This node's view of the Raft group (local, not linearizable). */
    private Response.Builder clusterStatus() {
        try {
            final ConsensusServer.Status status = consensus.status();
            final ClusterStatusResult.Builder result = ClusterStatusResult.newBuilder()
                    .setNodeId(status.nodeId())
                    .setRole(status.role())
                    .setTerm(status.term())
                    .setLeaderId(status.leaderId())
                    .setAppliedIndex(status.appliedIndex());
            status.contacts().forEach(contact -> result.addContacts(
                    PeerContact.newBuilder().setNodeId(contact.nodeId()).setLastContactMs(contact.lastContactMs())));
            return Response.newBuilder().setClusterStatus(result);
        } catch (IOException e) {
            return failure(Error.Code.UNAVAILABLE, "no Raft member: " + e.getMessage());
        }
    }

    /** Maps a Ratis failure: not the leader (with a hint), or unavailable for now. */
    private static Response.Builder replyFailure(RaftClientReply reply) {
        final NotLeaderException notLeader = reply.getNotLeaderException();
        if (notLeader != null) {
            final RaftPeer leader = notLeader.getSuggestedLeader();
            final Response.Builder response = failure(Error.Code.NOT_LEADER, "not the leader");
            if (leader != null) {
                try {
                    response.getErrorBuilder().setLeaderHint(Long.parseLong(leader.getId().toString()));
                } catch (NumberFormatException e) {
                    // Not one of our peer IDs: no hint.
                }
            }
            return response;
        }
        final String why = reply.getException() == null ? "request failed" : reply.getException().getClass().getSimpleName();
        return failure(Error.Code.UNAVAILABLE, why);
    }

    private static Response.Builder failure(Error.Code code, String message) {
        return Response.newBuilder().setError(error(code, message));
    }

    private static Error error(Error.Code code, String message) {
        return Error.newBuilder().setCode(code).setMessage(message == null ? "" : message).build();
    }
}
