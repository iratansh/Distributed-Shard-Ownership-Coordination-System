package dsoc.core.logging;

import java.util.Optional;

public enum LogLevel {
    TRACE,
    DEBUG,
    INFO,
    WARN,
    ERROR;

    /** Parses a lowercase level name: "trace", "debug", "info", "warn", "error". */
    public static Optional<LogLevel> parse(String text) {
        return switch (text) {
            case "trace" -> Optional.of(TRACE);
            case "debug" -> Optional.of(DEBUG);
            case "info" -> Optional.of(INFO);
            case "warn" -> Optional.of(WARN);
            case "error" -> Optional.of(ERROR);
            default -> Optional.empty();
        };
    }
}
