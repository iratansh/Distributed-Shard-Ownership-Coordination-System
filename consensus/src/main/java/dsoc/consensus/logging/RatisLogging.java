package dsoc.consensus.logging;

import dsoc.core.logging.LogLevel;
import dsoc.core.logging.LogSink;
import dsoc.core.logging.Logger;
import dsoc.core.logging.StderrSink;
import java.util.Objects;

/**
 * Routes Ratis's internal logging (SLF4J) into the node's log sink.
 *
 * <p>Ratis logs through SLF4J, which discovers its backend once per JVM through
 * {@link java.util.ServiceLoader}. This package provides that backend ({@link Slf4jProvider}), and
 * this class holds where its output goes. That makes {@link #install} the one deliberate piece of
 * global mutable state in our code (AGENTS.md §3, ADR-0005): SLF4J offers no way to pass a sink
 * explicitly. Our own code keeps using explicitly passed {@link Logger}s.
 *
 * <p>Until {@link #install} is called, Ratis output goes to stderr at WARN and above.
 */
public final class RatisLogging {

    private static volatile Logger target = defaultTarget();

    private RatisLogging() {}

    /**
     * Sends Ratis log output to {@code sink}, tagged {@code <nodeComponent>.ratis.<class>}, filtered
     * at {@link #effectiveLevel effectiveLevel(nodeLevel)}. Loggers Ratis created earlier switch
     * over immediately.
     */
    public static void install(LogSink sink, LogLevel nodeLevel, String nodeComponent) {
        Objects.requireNonNull(sink, "sink");
        final String component = nodeComponent.isEmpty() ? "ratis" : nodeComponent + ".ratis";
        target = new Logger(sink, effectiveLevel(nodeLevel), component);
    }

    /** Restores the default: stderr, WARN and above. */
    public static void reset() {
        target = defaultTarget();
    }

    /**
     * The level applied to Ratis output for a node running at {@code nodeLevel}.
     *
     * <p>Ratis logs routine events (every election, connection and log segment roll) at INFO, which
     * would drown the node's own INFO output. So at INFO, Ratis output starts at WARN; at DEBUG and
     * TRACE everything passes through. The node logs leader changes itself.
     */
    public static LogLevel effectiveLevel(LogLevel nodeLevel) {
        return nodeLevel == LogLevel.INFO ? LogLevel.WARN : nodeLevel;
    }

    static Logger target() {
        return target;
    }

    private static Logger defaultTarget() {
        return new Logger(new StderrSink(), LogLevel.WARN, "ratis");
    }
}
