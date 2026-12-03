package dsoc.core.logging;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * One log entry.
 *
 * @param time wall-clock time, for humans correlating logs across nodes. Never use log timestamps
 *     for protocol decisions.
 */
public record LogRecord(Instant time, LogLevel level, String component, String message) {

    private static final DateTimeFormatter TIMESTAMP =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").withZone(ZoneOffset.UTC);

    /**
     * Formats as one line without a trailing newline:
     *
     * <pre>2026-11-28T10:15:30.123456Z INFO  node1.raft: became leader term=3</pre>
     *
     * Newlines and carriage returns in the message are escaped so one record is always one line.
     */
    public String formatLine() {
        final StringBuilder line = new StringBuilder(48 + component.length() + message.length());
        line.append(TIMESTAMP.format(time)).append(' ');
        line.append(String.format("%-5s", level.name())).append(' ');
        line.append(component).append(": ");
        for (int i = 0; i < message.length(); i++) {
            final char c = message.charAt(i);
            switch (c) {
                case '\n' -> line.append("\\n");
                case '\r' -> line.append("\\r");
                default -> line.append(c);
            }
        }
        return line.toString();
    }
}
