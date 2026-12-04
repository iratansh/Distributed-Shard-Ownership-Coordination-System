package dsoc.core.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import dsoc.core.logging.LogLevel;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ConfigParserTest {

    // A minimal valid config. Tests append lines to introduce specific errors.
    private static final String MINIMAL =
            """
            node_id = 1
            cluster_id = test
            peer_listen = 0.0.0.0:7001
            client_listen = 0.0.0.0:8001
            data_dir = /tmp/dsoc
            member = 1@node1:7001
            """;

    private static String minimalWith(String extraLine) {
        return MINIMAL + extraLine + "\n";
    }

    /** Asserts that parsing fails and at least one error contains {@code expected}. */
    private static void expectError(String text, String expected) {
        final ConfigException e =
                assertThrows(ConfigException.class, () -> ConfigParser.parse(text, "test.conf"));
        if (e.errors().stream().noneMatch(message -> message.contains(expected))) {
            fail("no error contains '" + expected + "'; errors were:\n" + e.getMessage());
        }
    }

    // --- HostPort.parse ----------------------------------------------------------

    @Test
    void parsesHostnameAndPort() {
        assertEquals(new HostPort("node1.internal", 7001), HostPort.parse("node1.internal:7001").orElseThrow());
    }

    @Test
    void parsesIpv4Literal() {
        assertEquals(new HostPort("10.0.1.12", 65535), HostPort.parse("10.0.1.12:65535").orElseThrow());
    }

    @Test
    void parsesBracketedIpv6Literal() {
        assertEquals(new HostPort("fd00::3", 7001), HostPort.parse("[fd00::3]:7001").orElseThrow());
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "", "node1", "node1:", ":7001", "node1:0", "node1:65536", "node1:70x", "node1:-1",
        "node1:+5", "::1:7001", "[::1]7001", "[::1]:", "[node1]:7001", "node 1:7001", "[::1:7001",
    })
    void rejectsMalformedHostPort(String input) {
        assertTrue(HostPort.parse(input).isEmpty(), "input: '" + input + "'");
    }

    @ParameterizedTest
    @ValueSource(strings = {"node1:7001", "10.0.0.1:1", "[fd00::3]:7001"})
    void hostPortRoundTrips(String text) {
        assertEquals(text, HostPort.parse(text).orElseThrow().toString());
    }

    // --- parse: valid input ---------------------------------------------------------

    @Test
    void parsesCompleteConfig() throws ConfigException {
        final String text =
                """

                # Three-node cluster.
                node_id       = 2
                cluster_id    = test-cluster
                peer_listen   = 0.0.0.0:7001
                client_listen = 0.0.0.0:8001
                data_dir      = /var/lib/dsoc/node2
                log_level     = debug

                member = 1@node1.internal:7001
                member = 2@node2.internal:7001   # this node
                member = 3@[fd00::3]:7001
                """;
        final NodeConfig config = ConfigParser.parse(text, "<config>");

        assertEquals(2, config.nodeId());
        assertEquals("test-cluster", config.clusterId());
        assertEquals(new HostPort("0.0.0.0", 7001), config.peerListen());
        assertEquals(new HostPort("0.0.0.0", 8001), config.clientListen());
        assertEquals(Path.of("/var/lib/dsoc/node2"), config.dataDir());
        assertEquals(LogLevel.DEBUG, config.logLevel());
        assertEquals(
                List.of(
                        new ClusterMember(1, new HostPort("node1.internal", 7001)),
                        new ClusterMember(2, new HostPort("node2.internal", 7001)),
                        new ClusterMember(3, new HostPort("fd00::3", 7001))),
                config.members());
    }

    @Test
    void logLevelDefaultsToInfo() throws ConfigException {
        assertEquals(LogLevel.INFO, ConfigParser.parse(MINIMAL, "<config>").logLevel());
    }

    @Test
    void acceptsCrlfLineEndingsAndNoTrailingNewline() throws ConfigException {
        final NodeConfig config = ConfigParser.parse(
                "node_id = 1\r\ncluster_id = test\r\npeer_listen = a:1\r\nclient_listen = a:2\r\n"
                        + "data_dir = /d\r\nmember = 1@a:1",
                "<config>");
        assertEquals("test", config.clusterId());
        assertEquals(List.of(new ClusterMember(1, new HostPort("a", 1))), config.members());
    }

    // --- parse: errors ----------------------------------------------------------------

    @ParameterizedTest
    @ValueSource(strings = {"node_id", "cluster_id", "peer_listen", "client_listen", "data_dir"})
    void reportsEveryMissingRequiredKey(String key) {
        expectError("", "missing required key '" + key + "'");
    }

    @Test
    void reportsMissingMembers() {
        expectError("", "at least one 'member' entry is required");
    }

    @Test
    void errorsIncludeSourceNameAndLineNumber() {
        expectError(minimalWith("nodeid = 1"), "test.conf:7: unknown key 'nodeid'");
    }

    @Test
    void collectsMultipleErrors() {
        final ConfigException e = assertThrows(
                ConfigException.class,
                () -> ConfigParser.parse(minimalWith("bogus = 1\nlog_level = loud"), "test.conf"));
        assertEquals(2, e.errors().size(), e.getMessage());
    }

    @Test
    void rejectsLineWithoutEquals() {
        expectError(minimalWith("node_id 1"), "expected 'key = value'");
    }

    @Test
    void rejectsMissingKeyOrValue() {
        expectError(minimalWith("= 1"), "missing key");
        expectError(minimalWith("log_level ="), "missing value for 'log_level'");
    }

    @Test
    void rejectsDuplicateSingleValuedKey() {
        expectError(minimalWith("cluster_id = other"), "duplicate key 'cluster_id'");
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1", "abc", "1.5", "99999999999999999999"})
    void rejectsInvalidNodeId(String value) {
        expectError(MINIMAL.replace("node_id = 1", "node_id = " + value), "node_id must be a positive integer");
    }

    @Test
    void rejectsInvalidClusterId() {
        expectError(MINIMAL.replace("cluster_id = test", "cluster_id = has space"), "cluster_id must be");
    }

    @Test
    void rejectsInvalidLogLevel() {
        expectError(minimalWith("log_level = INFO"), "log_level must be one of");
    }

    @Test
    void metricsListenIsOptional() throws ConfigException {
        assertTrue(ConfigParser.parse(MINIMAL, "<config>").metricsListen().isEmpty());
        assertEquals(new HostPort("0.0.0.0", 9100),
                ConfigParser.parse(minimalWith("metrics_listen = 0.0.0.0:9100"), "<config>").metricsListen().orElseThrow());
        expectError(minimalWith("metrics_listen = nonsense"), "metrics_listen must be <host>:<port>");
    }

    @Test
    void logSegmentSizeDefaultsAndCanBeSet() throws ConfigException {
        assertEquals(NodeConfig.DEFAULT_LOG_SEGMENT_KIB, ConfigParser.parse(MINIMAL, "<config>").logSegmentKib());
        assertEquals(256, ConfigParser.parse(minimalWith("log_segment_kib = 256"), "<config>").logSegmentKib());
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "63", "1048577", "big"})
    void rejectsInvalidLogSegmentSize(String value) {
        expectError(minimalWith("log_segment_kib = " + value), "log_segment_kib must be an integer from 64 to");
    }

    @Test
    void snapshotThresholdDefaultsAndCanBeSet() throws ConfigException {
        assertEquals(NodeConfig.DEFAULT_SNAPSHOT_THRESHOLD, ConfigParser.parse(MINIMAL, "<config>").snapshotThreshold());
        assertEquals(64, ConfigParser.parse(minimalWith("snapshot_threshold = 64"), "<config>").snapshotThreshold());
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-5", "ten", "1000000001"})
    void rejectsInvalidSnapshotThreshold(String value) {
        expectError(minimalWith("snapshot_threshold = " + value), "snapshot_threshold must be an integer from 1 to");
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "member = node2:7001", "member = 0@node2:7001", "member = 2@node2", "member = x@a:1",
    })
    void rejectsMalformedMember(String line) {
        expectError(minimalWith(line), "invalid member");
    }

    @Test
    void rejectsDuplicateMemberId() {
        expectError(minimalWith("member = 1@node2:7001"), "duplicate member id 1");
    }

    @Test
    void rejectsDuplicateMemberAddress() {
        expectError(minimalWith("member = 2@node1:7001"), "duplicate member address node1:7001");
    }

    @Test
    void rejectsNodeMissingFromMembers() {
        expectError(MINIMAL.replace("node_id = 1", "node_id = 9"), "node_id 9 is not listed");
    }

    @Test
    void rejectsIdenticalPeerAndClientListen() {
        expectError(MINIMAL.replace("0.0.0.0:8001", "0.0.0.0:7001"),
                "peer_listen and client_listen must be different");
    }

    // --- load ---------------------------------------------------------------------------

    @Test
    void reportsMissingFile() {
        final ConfigException e = assertThrows(
                ConfigException.class, () -> ConfigParser.load(Path.of("/nonexistent/dsoc.conf")));
        assertEquals(List.of("/nonexistent/dsoc.conf: cannot open file"), e.errors());
    }

    @ParameterizedTest
    @ValueSource(strings = {"local-3node", "localhost-3node"})
    void shippedLocalClusterConfigsAreValid(String name) throws ConfigException {
        final Path dir = Path.of(System.getProperty("dsoc.sourceDir"), "deployment", "configs", name);
        for (long id = 1; id <= 3; id++) {
            final NodeConfig config = ConfigParser.load(dir.resolve("node" + id + ".conf"));
            assertEquals(id, config.nodeId());
            assertEquals(3, config.members().size());
            assertFalse(config.clusterId().isEmpty());
        }
    }
}
