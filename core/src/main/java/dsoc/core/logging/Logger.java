package dsoc.core.logging;

import java.time.Instant;
import java.util.Objects;

/**
 * Tags messages with a component name and filters by level.
 *
 * <p>Loggers are passed explicitly to the components that use them; there is no global or static
 * logger. A Logger is immutable and safe to share between threads as long as its sink is.
 *
 * <p>Messages use {@code {}} placeholders, filled from the arguments in order. Arguments are not
 * formatted when the level is disabled.
 */
public final class Logger {

    private static final Logger DISABLED = new Logger(null, LogLevel.ERROR, "");

    private final LogSink sink;
    private final LogLevel minLevel;
    private final String component;

    public Logger(LogSink sink, LogLevel minLevel, String component) {
        this.sink = sink;
        this.minLevel = Objects.requireNonNull(minLevel);
        this.component = Objects.requireNonNull(component);
    }

    /** A logger that discards everything. */
    public static Logger disabled() {
        return DISABLED;
    }

    /** Returns a logger for a sub-component: "node1" becomes "node1.raft". */
    public Logger child(String name) {
        return new Logger(sink, minLevel, component.isEmpty() ? name : component + "." + name);
    }

    public boolean enabled(LogLevel level) {
        return sink != null && level.compareTo(minLevel) >= 0;
    }

    public String component() {
        return component;
    }

    public void log(LogLevel level, String pattern, Object... args) {
        if (!enabled(level)) {
            return;
        }
        sink.write(new LogRecord(Instant.now(), level, component, format(pattern, args)));
    }

    public void trace(String pattern, Object... args) {
        log(LogLevel.TRACE, pattern, args);
    }

    public void debug(String pattern, Object... args) {
        log(LogLevel.DEBUG, pattern, args);
    }

    public void info(String pattern, Object... args) {
        log(LogLevel.INFO, pattern, args);
    }

    public void warn(String pattern, Object... args) {
        log(LogLevel.WARN, pattern, args);
    }

    public void error(String pattern, Object... args) {
        log(LogLevel.ERROR, pattern, args);
    }

    /** Replaces each {@code {}} with the next argument. Surplus placeholders are left as is. */
    static String format(String pattern, Object[] args) {
        if (args.length == 0) {
            return pattern;
        }
        final StringBuilder out = new StringBuilder(pattern.length() + 16 * args.length);
        int next = 0;
        int i = 0;
        while (i < pattern.length()) {
            if (next < args.length
                    && pattern.charAt(i) == '{'
                    && i + 1 < pattern.length()
                    && pattern.charAt(i + 1) == '}') {
                out.append(args[next++]);
                i += 2;
            } else {
                out.append(pattern.charAt(i++));
            }
        }
        return out.toString();
    }
}
