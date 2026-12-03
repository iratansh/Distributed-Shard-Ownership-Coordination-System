package dsoc.consensus.logging;

import dsoc.core.logging.LogLevel;
import dsoc.core.logging.Logger;
import org.slf4j.Marker;
import org.slf4j.event.Level;
import org.slf4j.helpers.LegacyAbstractLogger;
import org.slf4j.helpers.MessageFormatter;

/**
 * An SLF4J logger that forwards to {@link RatisLogging#target()}. It holds no sink itself, so a
 * logger created before {@link RatisLogging#install} (typically a static field in Ratis) follows
 * later installs.
 */
final class Slf4jLogger extends LegacyAbstractLogger {

    private static final long serialVersionUID = 1L;

    /** At most this many causes are described after an exception. */
    private static final int MAX_CAUSES = 5;

    private final String component;

    Slf4jLogger(String name) {
        this.name = name;
        this.component = shortName(name);
    }

    /** {@code org.apache.ratis.server.impl.RaftServerImpl} becomes {@code RaftServerImpl}. */
    static String shortName(String loggerName) {
        final int dot = loggerName.lastIndexOf('.');
        return dot >= 0 && dot + 1 < loggerName.length() ? loggerName.substring(dot + 1) : loggerName;
    }

    /** One-line description of an exception and its causes (log records are single lines). */
    static String describe(Throwable thrown) {
        final StringBuilder text = new StringBuilder(thrown.toString());
        final StackTraceElement[] frames = thrown.getStackTrace();
        if (frames.length > 0) {
            text.append(" at ").append(frames[0]);
        }
        Throwable cause = thrown.getCause();
        for (int i = 0; cause != null && i < MAX_CAUSES; i++) {
            text.append(" <- caused by ").append(cause);
            cause = cause.getCause(); // Bounded by MAX_CAUSES, so cause cycles cannot loop forever.
        }
        return text.toString();
    }

    private static LogLevel toLogLevel(Level level) {
        return switch (level) {
            case TRACE -> LogLevel.TRACE;
            case DEBUG -> LogLevel.DEBUG;
            case INFO -> LogLevel.INFO;
            case WARN -> LogLevel.WARN;
            case ERROR -> LogLevel.ERROR;
        };
    }

    @Override
    public boolean isTraceEnabled() {
        return RatisLogging.target().enabled(LogLevel.TRACE);
    }

    @Override
    public boolean isDebugEnabled() {
        return RatisLogging.target().enabled(LogLevel.DEBUG);
    }

    @Override
    public boolean isInfoEnabled() {
        return RatisLogging.target().enabled(LogLevel.INFO);
    }

    @Override
    public boolean isWarnEnabled() {
        return RatisLogging.target().enabled(LogLevel.WARN);
    }

    @Override
    public boolean isErrorEnabled() {
        return RatisLogging.target().enabled(LogLevel.ERROR);
    }

    @Override
    protected String getFullyQualifiedCallerName() {
        return null;
    }

    @Override
    protected void handleNormalizedLoggingCall(
            Level level, Marker marker, String pattern, Object[] arguments, Throwable thrown) {
        final LogLevel logLevel = toLogLevel(level);
        final Logger target = RatisLogging.target();
        if (!target.enabled(logLevel)) {
            return;
        }
        String message = MessageFormatter.basicArrayFormat(pattern, arguments);
        if (thrown != null) {
            message = message + " | " + describe(thrown);
        }
        target.child(component).log(logLevel, "{}", message);
    }
}
