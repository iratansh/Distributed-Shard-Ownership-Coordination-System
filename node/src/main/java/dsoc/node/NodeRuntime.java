package dsoc.node;

import dsoc.consensus.ConsensusOptions;
import dsoc.consensus.ConsensusServer;
import dsoc.consensus.CoordinationStateMachine;
import dsoc.core.config.NodeConfig;
import dsoc.core.logging.Logger;
import java.io.IOException;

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
    private State state;

    private NodeRuntime(Logger log, ConsensusServer consensus) {
        this.log = log;
        this.consensus = consensus;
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
        final ConsensusServer consensus = ConsensusServer.start(
                config,
                ConsensusOptions.DEFAULTS.withSnapshotThreshold(config.snapshotThreshold()),
                new CoordinationStateMachine(log.child("statemachine")),
                format,
                log.child("consensus"));
        final NodeRuntime runtime = new NodeRuntime(log, consensus);
        log.info("state {}", State.RUNNING);
        return runtime;
    }

    synchronized State state() {
        return state;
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
