package dsoc.core.logging;

/** Destination for log records. Implementations must be safe to call from multiple threads. */
@FunctionalInterface
public interface LogSink {
    void write(LogRecord record);
}
