package dsoc.core.logging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class LoggerTest {

    /** Collects records in memory. */
    private static final class CaptureSink implements LogSink {
        private final List<LogRecord> records = new ArrayList<>();

        @Override
        public synchronized void write(LogRecord record) {
            records.add(record);
        }

        synchronized List<LogRecord> records() {
            return List.copyOf(records);
        }
    }

    @Test
    void parsesLevelNames() {
        assertEquals(Optional.of(LogLevel.TRACE), LogLevel.parse("trace"));
        assertEquals(Optional.of(LogLevel.DEBUG), LogLevel.parse("debug"));
        assertEquals(Optional.of(LogLevel.INFO), LogLevel.parse("info"));
        assertEquals(Optional.of(LogLevel.WARN), LogLevel.parse("warn"));
        assertEquals(Optional.of(LogLevel.ERROR), LogLevel.parse("error"));
        assertTrue(LogLevel.parse("INFO").isEmpty());
        assertTrue(LogLevel.parse("verbose").isEmpty());
    }

    @Test
    void filtersMessagesBelowMinimumLevel() {
        final CaptureSink sink = new CaptureSink();
        final Logger log = new Logger(sink, LogLevel.INFO, "node1");

        log.debug("dropped");
        log.info("kept {}", 1);
        log.error("kept {}", 2);

        final List<LogRecord> records = sink.records();
        assertEquals(2, records.size());
        assertEquals(LogLevel.INFO, records.get(0).level());
        assertEquals("kept 1", records.get(0).message());
        assertEquals(LogLevel.ERROR, records.get(1).level());
        assertEquals("kept 2", records.get(1).message());
    }

    @Test
    void doesNotFormatArgumentsForDisabledLevels() {
        final AtomicInteger formatted = new AtomicInteger();
        final Object counter = new Object() {
            @Override
            public String toString() {
                formatted.incrementAndGet();
                return "counted";
            }
        };
        final Logger log = new Logger(new CaptureSink(), LogLevel.WARN, "node1");

        log.info("{}", counter);
        assertEquals(0, formatted.get());
        log.warn("{}", counter);
        assertEquals(1, formatted.get());
    }

    @Test
    void fillsPlaceholdersInOrderAndLeavesSurplusOnes() {
        assertEquals("a=1 b=2", Logger.format("a={} b={}", new Object[] {1, 2}));
        assertEquals("a=1 b={}", Logger.format("a={} b={}", new Object[] {1}));
        assertEquals("no placeholders", Logger.format("no placeholders", new Object[] {1}));
        assertEquals("null", Logger.format("{}", new Object[] {null}));
    }

    @Test
    void childAppendsComponentName() {
        final CaptureSink sink = new CaptureSink();
        final Logger raftLog = new Logger(sink, LogLevel.TRACE, "node1").child("raft").child("log");
        assertEquals("node1.raft.log", raftLog.component());
        raftLog.trace("x");
        assertEquals("node1.raft.log", sink.records().getFirst().component());
    }

    @Test
    void childOfUnnamedLoggerHasNoLeadingDot() {
        assertEquals("raft", new Logger(new CaptureSink(), LogLevel.INFO, "").child("raft").component());
    }

    @Test
    void disabledLoggerEmitsNothing() {
        final Logger log = Logger.disabled();
        assertFalse(log.enabled(LogLevel.ERROR));
        log.error("nowhere"); // Must not throw.
    }

    @Test
    void concurrentLoggingDeliversEveryRecord() throws InterruptedException {
        final CaptureSink sink = new CaptureSink();
        final Logger log = new Logger(sink, LogLevel.INFO, "node1");
        final int threads = 4;
        final int perThread = 500;

        final List<Thread> workers = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            final Logger worker = log.child("worker" + t);
            workers.add(Thread.ofPlatform().start(() -> {
                for (int i = 0; i < perThread; i++) {
                    worker.info("message {}", i);
                }
            }));
        }
        for (final Thread worker : workers) {
            worker.join();
        }
        assertEquals(threads * perThread, sink.records().size());
    }

    @Test
    void formatsLineWithIsoTimestampLevelComponentAndMessage() {
        final LogRecord record = new LogRecord(
                Instant.parse("2026-11-28T10:15:30.123456Z"), LogLevel.INFO, "node1.raft", "became leader term=3");
        assertEquals("2026-11-28T10:15:30.123456Z INFO  node1.raft: became leader term=3", record.formatLine());
    }

    @Test
    void escapesLineBreaksInMessage() {
        final String line = new LogRecord(Instant.EPOCH, LogLevel.ERROR, "c", "a\nb\rc").formatLine();
        assertFalse(line.contains("\n"));
        assertFalse(line.contains("\r"));
        assertTrue(line.endsWith("c: a\\nb\\rc"), line);
    }
}
