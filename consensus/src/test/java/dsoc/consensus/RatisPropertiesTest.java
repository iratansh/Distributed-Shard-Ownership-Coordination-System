package dsoc.consensus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.core.config.ClusterMember;
import dsoc.core.config.HostPort;
import dsoc.core.config.NodeConfig;
import dsoc.core.logging.LogLevel;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class RatisPropertiesTest {

    private static NodeConfig config() {
        return new NodeConfig(
                2,
                "dsoc-test",
                new HostPort("0.0.0.0", 7002),
                new HostPort("0.0.0.0", 8002),
                Path.of("/var/lib/dsoc"),
                LogLevel.INFO,
                List.of(
                        new ClusterMember(1, new HostPort("node1", 7001)),
                        new ClusterMember(2, new HostPort("node2", 7002)),
                        new ClusterMember(3, new HostPort("fd00::3", 7003))));
    }

    @Test
    void groupIdIsANameBasedUuidOfTheClusterId() {
        assertEquals(
                UUID.nameUUIDFromBytes("dsoc-test".getBytes(StandardCharsets.UTF_8)),
                ClusterGroup.groupId("dsoc-test").getUuid());
        assertEquals(ClusterGroup.groupId("a"), ClusterGroup.groupId("a"));
        assertNotEquals(ClusterGroup.groupId("a"), ClusterGroup.groupId("b"));
    }

    @Test
    void groupListsEveryMemberWithItsPeerAddress() {
        final RaftGroup group = ClusterGroup.group(config());

        assertEquals(ClusterGroup.groupId("dsoc-test"), group.getGroupId());
        assertEquals(3, group.getPeers().size());
        assertEquals("node1:7001", group.getPeer(RaftPeerId.valueOf("1")).getAddress());
        assertEquals("node2:7002", group.getPeer(RaftPeerId.valueOf("2")).getAddress());
        assertEquals("[fd00::3]:7003", group.getPeer(RaftPeerId.valueOf("3")).getAddress());
    }

    @Test
    void propertiesBindPeerListenAndUseDataDir() {
        final RaftProperties properties = RatisProperties.forNode(config(), ConsensusOptions.DEFAULTS);

        assertEquals("0.0.0.0", GrpcConfigKeys.Server.host(properties));
        assertEquals(7002, GrpcConfigKeys.Server.port(properties));
        assertEquals(
                List.of(new File("/var/lib/dsoc/ratis")), RaftServerConfigKeys.storageDir(properties));
    }

    @Test
    void propertiesUseConfiguredElectionTimeouts() {
        final ConsensusOptions options = ConsensusOptions.DEFAULTS.withElectionTimeouts(Duration.ofMillis(300), Duration.ofMillis(700));
        final RaftProperties properties = RatisProperties.forNode(config(), options);

        assertEquals(300, RaftServerConfigKeys.Rpc.timeoutMin(properties).toLong(TimeUnit.MILLISECONDS));
        assertEquals(700, RaftServerConfigKeys.Rpc.timeoutMax(properties).toLong(TimeUnit.MILLISECONDS));
    }

    @Test
    void generatedPropertiesAreSafe() {
        final RaftProperties properties = RatisProperties.forNode(config(), ConsensusOptions.DEFAULTS);

        assertEquals(List.of(), RatisProperties.safetyViolations(properties));
        RatisProperties.requireSafe(properties);
        assertEquals(RaftServerConfigKeys.Read.Option.LINEARIZABLE, RaftServerConfigKeys.Read.option(properties));
    }

    static Stream<Arguments> unsafeChanges() {
        return Stream.of(
                Arguments.of(
                        "unsafe-flush",
                        (Consumer<RaftProperties>) p -> RaftServerConfigKeys.Log.setUnsafeFlushEnabled(p, true)),
                Arguments.of(
                        "async-flush",
                        (Consumer<RaftProperties>) p -> RaftServerConfigKeys.Log.setAsyncFlushEnabled(p, true)),
                Arguments.of(
                        "read.option",
                        (Consumer<RaftProperties>) p ->
                                RaftServerConfigKeys.Read.setOption(p, RaftServerConfigKeys.Read.Option.DEFAULT)),
                Arguments.of(
                        "leader.lease",
                        (Consumer<RaftProperties>) p -> RaftServerConfigKeys.Read.setLeaderLeaseEnabled(p, true)),
                Arguments.of(
                        "heartbeat-check",
                        (Consumer<RaftProperties>) p ->
                                RaftServerConfigKeys.Read.setLeaderHeartbeatCheckEnabled(p, false)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("unsafeChanges")
    void rejectsEachUnsafeSetting(String key, Consumer<RaftProperties> change) {
        final RaftProperties properties = RatisProperties.forNode(config(), ConsensusOptions.DEFAULTS);
        change.accept(properties);

        final List<String> violations = RatisProperties.safetyViolations(properties);
        assertEquals(1, violations.size(), violations::toString);
        assertTrue(violations.get(0).contains(key), violations.get(0));
        final IllegalStateException e =
                assertThrows(IllegalStateException.class, () -> RatisProperties.requireSafe(properties));
        assertTrue(e.getMessage().contains(key), e.getMessage());
    }

    @Test
    void rejectsInvalidElectionTimeouts() {
        assertThrows(
                IllegalArgumentException.class,
                () -> ConsensusOptions.DEFAULTS.withElectionTimeouts(Duration.ZERO, Duration.ofSeconds(1)));
        assertThrows(
                IllegalArgumentException.class,
                () -> ConsensusOptions.DEFAULTS.withElectionTimeouts(Duration.ofSeconds(1), Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class, () -> ConsensusOptions.DEFAULTS.withSnapshotThreshold(0));
        assertTrue(ConsensusOptions.DEFAULTS.electionTimeoutMin().compareTo(Duration.ofMillis(300)) > 0);
    }

    @Test
    void snapshotsAreTakenAutomaticallyAtTheThreshold() {
        final RaftProperties properties =
                RatisProperties.forNode(config(), ConsensusOptions.DEFAULTS.withSnapshotThreshold(64));

        assertTrue(RaftServerConfigKeys.Snapshot.autoTriggerEnabled(properties));
        assertEquals(64, RaftServerConfigKeys.Snapshot.autoTriggerThreshold(properties));
        assertEquals(64, RaftServerConfigKeys.Snapshot.creationGap(properties));
        assertEquals(RatisProperties.SNAPSHOTS_RETAINED, RaftServerConfigKeys.Snapshot.retentionFileNum(properties));
    }

    @Test
    void theLogIsPurgedUpToTheSnapshotInSegmentsOfTheConfiguredSize() {
        final RaftProperties properties = RatisProperties.forNode(
                config(), ConsensusOptions.DEFAULTS.withSnapshotThreshold(500).withLogSegmentBytes(256 * 1024));

        assertEquals(256 * 1024, RaftServerConfigKeys.Log.segmentSizeMax(properties).getSize());
        assertEquals(256 * 1024, RaftServerConfigKeys.Log.preallocatedSize(properties).getSize());
        assertTrue(RaftServerConfigKeys.Log.purgeUptoSnapshotIndex(properties), "lagging followers do not pin the log");
        assertEquals(500, RaftServerConfigKeys.Log.purgePreservationLogNum(properties));
        assertEquals(500, RaftServerConfigKeys.Log.purgeGap(properties));

        final RaftProperties defaults = RatisProperties.forNode(config(), ConsensusOptions.DEFAULTS);
        assertEquals(8L * 1024 * 1024, RaftServerConfigKeys.Log.segmentSizeMax(defaults).getSize());
        assertEquals(4L * 1024 * 1024, RaftServerConfigKeys.Log.preallocatedSize(defaults).getSize());
        assertThrows(IllegalArgumentException.class, () -> ConsensusOptions.DEFAULTS.withLogSegmentBytes(1024));
    }

    @Test
    void overridesAreAppliedButCannotPassTheSafetyCheck() {
        final RaftProperties tuned = RatisProperties.forNode(
                config(),
                ConsensusOptions.DEFAULTS.withOverrides(p -> RaftServerConfigKeys.Log.setPurgeGap(p, 8)));
        assertEquals(8, RaftServerConfigKeys.Log.purgeGap(tuned));
        RatisProperties.requireSafe(tuned);

        final RaftProperties unsafe = RatisProperties.forNode(
                config(),
                ConsensusOptions.DEFAULTS.withOverrides(p -> RaftServerConfigKeys.Log.setUnsafeFlushEnabled(p, true)));
        assertThrows(IllegalStateException.class, () -> RatisProperties.requireSafe(unsafe));
    }
}
