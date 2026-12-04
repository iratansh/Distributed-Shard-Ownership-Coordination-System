package dsoc.node;

import dsoc.consensus.ConsensusOptions;
import dsoc.consensus.ConsensusServer;
import dsoc.consensus.CoordinationStateMachine;
import dsoc.consensus.RatisMetricsCollector;
import dsoc.core.config.NodeConfig;
import dsoc.core.logging.Logger;
import dsoc.observability.JvmMetrics;
import dsoc.observability.Metrics;
import dsoc.observability.MetricsServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.Optional;
import org.apache.ratis.conf.RaftProperties;
import java.util.concurrent.CompletableFuture;

/**
 * A running node: owns the node's components and their start/stop order.
 *
 * <p>Lifecycle: {@code STARTING → RUNNING → STOPPING → STOPPED}. While running, the node's Raft
 * role (follower, candidate, leader) is managed by Ratis and logged on leader changes.
 *
 * <p>Thread-safe: {@link #close} may be called from a shutdown hook while another thread reads
 * {@link #state}.
 */
final class NodeRuntime implements AutoCloseable {

    enum State {
        STARTING,
        RUNNING,
        STOPPING,
        STOPPED
    }

    private final Logger log;
    private final ConsensusServer consensus;
    private final ClientService clients;
    private final Optional<MetricsServer> metricsServer;
    private State state;

    private NodeRuntime(Logger log, ConsensusServer consensus, ClientService clients, Optional<MetricsServer> metricsServer) {
        this.metricsServer = metricsServer;
        this.log = log;
        this.consensus = consensus;
        this.clients = clients;
        this.state = State.RUNNING;
    }

    /**
     * Starts every component. On failure, components already started are stopped and the
     * exception is rethrown.
     *
     * @param format create this node's Raft storage (first start of a brand-new node only)
     */
    static NodeRuntime start(NodeConfig config, boolean format, Logger log) throws IOException {
        log.info("state {}", State.STARTING);
        final Metrics metrics = config.metricsListen().isPresent() ? new Metrics() : Metrics.NOOP;
        final CoordinationStateMachine stateMachine = new CoordinationStateMachine(log.child("statemachine"), metrics);
        final ConsensusServer consensus = ConsensusServer.start(
                config,
                ConsensusOptions.DEFAULTS
                        .withSnapshotThreshold(config.snapshotThreshold())
                        .withLogSegmentBytes(config.logSegmentKib() * 1024L)
                        .withOverrides(properties -> ratisOverrides(properties, log)),
                stateMachine,
                format,
                log.child("consensus"));
        final ClientService clients;
        final Optional<MetricsServer> metricsServer;
        try {
            clients = ClientService.start(config, consensus, stateMachine, metrics, log.child("clients"));
            metricsServer = startMetrics(config, consensus, metrics, log);
        } catch (IOException | RuntimeException e) {
            try {
                consensus.close();
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
        final NodeRuntime runtime = new NodeRuntime(log, consensus, clients, metricsServer);
        log.info("state {}", State.RUNNING);
        return runtime;
    }

    /**
     * Expert tuning (ROADMAP M10): JVM system properties {@code -Ddsoc.ratis.<key>=<value>} are
     * applied to Ratis's properties last. The safety check runs afterwards, so these cannot
     * weaken the settings in ADR-0005; see docs/performance.md.
     */
    private static void ratisOverrides(RaftProperties properties, Logger log) {
        final String prefix = "dsoc.ratis.";
        for (final String name : System.getProperties().stringPropertyNames()) {
            if (name.startsWith(prefix)) {
                final String key = name.substring(prefix.length());
                properties.set(key, System.getProperty(name));
                log.info("Ratis override {} = {}", key, System.getProperty(name));
            }
        }
    }

    /** Serves metrics on {@code metrics_listen}, if configured (ROADMAP M10). */
    private static Optional<MetricsServer> startMetrics(NodeConfig config, ConsensusServer consensus, Metrics metrics, Logger log)
            throws IOException {
        if (config.metricsListen().isEmpty()) {
            return Optional.empty();
        }
        metrics.addCollector(new JvmMetrics());
        metrics.addCollector(new RatisMetricsCollector());
        metrics.addCollector(sink -> {
            try {
                final ConsensusServer.Status status = consensus.status();
                sink.gauge("dsoc_raft_term", "Current Raft term", Map.of(), (double) status.term());
                sink.gauge("dsoc_raft_is_leader", "1 if this node is the leader", Map.of(), status.role().equals("LEADER") ? 1 : 0);
                sink.gauge("dsoc_raft_applied_index", "Last log index applied", Map.of(), (double) status.appliedIndex());
                for (final ConsensusServer.PeerContact contact : status.contacts()) {
                    sink.gauge("dsoc_raft_peer_last_contact_seconds", "Time since this node last heard from the peer",
                            Map.of("peer", Long.toString(contact.nodeId())), contact.lastContactMs() / 1000.0);
                }
            } catch (IOException e) {
                // No member: nothing to report.
            }
        });
        final MetricsServer server = MetricsServer.start(
                new InetSocketAddress(config.metricsListen().get().host(), config.metricsListen().get().port()), metrics);
        log.info("serving metrics on http://{}/metrics", server.address());
        return Optional.of(server);
    }

    synchronized State state() {
        return state;
    }

    /**
     * Completes, with a reason, if this node's Raft member stops without the node being shut down
     * (see {@link ConsensusServer#stoppedUnexpectedly()}). The node should then exit.
     */
    CompletableFuture<String> failed() {
        return consensus.stoppedUnexpectedly();
    }

    /** Whether this node's last known group configuration no longer includes it. */
    boolean removedFromGroup() {
        return !consensus.isMember();
    }

    /** Stops every component. Idempotent. */
    @Override
    public void close() {
        synchronized (this) {
            if (state != State.RUNNING) {
                return;
            }
            state = State.STOPPING;
        }
        log.info("state {}", State.STOPPING);
        metricsServer.ifPresent(MetricsServer::close);
        clients.close();
        try {
            consensus.close();
        } catch (IOException | RuntimeException e) {
            log.error("error while stopping the Raft server: {}", e);
        }
        synchronized (this) {
            state = State.STOPPED;
        }
        log.info("state {}", State.STOPPED);
    }
}
