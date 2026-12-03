package dsoc.core.logging;

import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

/**
 * Writes each record to stderr as one line, with a single write under a lock so lines from
 * different threads never interleave.
 *
 * <p>Limitation: this sink is synchronous. The write can block if stderr is a full pipe, which
 * would stall the calling thread (including an event loop). If that shows up on latency-sensitive
 * paths, replace it with an asynchronous sink backed by a bounded queue.
 */
public final class StderrSink implements LogSink {

    // Unbuffered stream on fd 2, so each line is exactly one write(2).
    private final OutputStream out = new FileOutputStream(FileDescriptor.err);

    @Override
    public void write(LogRecord record) {
        final byte[] line = (record.formatLine() + "\n").getBytes(StandardCharsets.UTF_8);
        synchronized (this) {
            try {
                out.write(line);
            } catch (IOException ignored) {
                // Nowhere left to report a failure to write logs.
            }
        }
    }
}
