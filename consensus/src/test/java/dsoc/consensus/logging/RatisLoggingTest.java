package dsoc.consensus.logging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.core.logging.LogLevel;
import dsoc.core.logging.LogRecord;
import dsoc.core.logging.LogSink;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class RatisLoggingTest {

    private static final String RATIS_CLASS = "org.apache.ratis.server.impl.RaftServerImpl";

    private static final class CaptureSink implements LogSink {
        final List<LogRecord> records = new ArrayList<>();

        @Override
        public synchronized void write(LogRecord record) {
            records.add(record);
        }
    }

    @AfterEach
    void restoreDefault() {
        RatisLogging.reset();
    }

    @Test
    void slf4jUsesOurProvider() {
        assertInstanceOf(Slf4jProvider.LoggerFactory.class, LoggerFactory.getILoggerFactory());
    }

    @Test
    void formatsArgumentsAndTagsTheComponent() {
        final CaptureSink sink = new CaptureSink();
        RatisLogging.install(sink, LogLevel.INFO, "node1");

        LoggerFactory.getLogger(RATIS_CLASS).warn("{} changes role from {} to {}", "1@group-A", "FOLLOWER", "LEADER");

        assertEquals(1, sink.records.size());
        final LogRecord record = sink.records.get(0);
        assertEquals(LogLevel.WARN, record.level());
        assertEquals("node1.ratis.RaftServerImpl", record.component());
        assertEquals("1@group-A changes role from FOLLOWER to LEADER", record.message());
    }

    @Test
    void ratisInfoIsHiddenAtNodeLevelInfoButShownAtDebug() {
        final CaptureSink sink = new CaptureSink();
        final Logger ratis = LoggerFactory.getLogger(RATIS_CLASS);

        RatisLogging.install(sink, LogLevel.INFO, "node1");
        ratis.info("routine");
        ratis.debug("detail");
        assertEquals(List.of(), sink.records);

        RatisLogging.install(sink, LogLevel.DEBUG, "node1");
        ratis.info("routine");
        ratis.debug("detail");
        ratis.trace("noise");
        assertEquals(List.of("routine", "detail"), sink.records.stream().map(LogRecord::message).toList());
    }

    @Test
    void loggerCreatedBeforeInstallFollowsTheInstall() {
        final Logger early = LoggerFactory.getLogger("org.apache.ratis.Early");
        final CaptureSink sink = new CaptureSink();

        RatisLogging.install(sink, LogLevel.WARN, "node2");
        early.error("late message");

        assertEquals(1, sink.records.size());
        assertEquals("node2.ratis.Early", sink.records.get(0).component());
    }

    @Test
    void exceptionsAreDescribedOnOneLineWithTheirCauses() {
        final CaptureSink sink = new CaptureSink();
        RatisLogging.install(sink, LogLevel.INFO, "node1");

        final Exception failure = new IllegalStateException("append failed", new IOException("disk full"));
        LoggerFactory.getLogger(RATIS_CLASS).warn("flush for {} failed", "segment-7", failure);

        final String message = sink.records.get(0).message();
        assertTrue(message.startsWith("flush for segment-7 failed | java.lang.IllegalStateException: append failed at "), message);
        assertTrue(message.endsWith(" <- caused by java.io.IOException: disk full"), message);
        assertTrue(message.indexOf('\n') < 0, message);
    }

    @ParameterizedTest
    @CsvSource({"TRACE,TRACE", "DEBUG,DEBUG", "INFO,WARN", "WARN,WARN", "ERROR,ERROR"})
    void effectiveLevel(LogLevel node, LogLevel ratis) {
        assertEquals(ratis, RatisLogging.effectiveLevel(node));
    }

    @Test
    void shortNameKeepsTheClassName() {
        assertEquals("RaftServerImpl", Slf4jLogger.shortName(RATIS_CLASS));
        assertEquals("plain", Slf4jLogger.shortName("plain"));
        assertEquals("trailing.", Slf4jLogger.shortName("trailing."));
    }
}
