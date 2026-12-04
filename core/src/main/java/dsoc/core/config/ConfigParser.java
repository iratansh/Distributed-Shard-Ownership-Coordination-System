package dsoc.core.config;

import dsoc.core.logging.LogLevel;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Parses and validates node configuration files: one {@code key = value} per line, {@code #}
 * comments. See docs/configuration.md for the format.
 */
public final class ConfigParser {

    private static final int MAX_CLUSTER_ID_LENGTH = 64;
    private static final Pattern CLUSTER_ID = Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private static final long MAX_SNAPSHOT_THRESHOLD = 1_000_000_000L;

    private ConfigParser() {}

    /** Reads and parses a configuration file. */
    public static NodeConfig load(Path path) throws ConfigException {
        final String text;
        try {
            text = Files.readString(path, StandardCharsets.UTF_8);
        } catch (NoSuchFileException e) {
            throw new ConfigException(List.of(path + ": cannot open file"));
        } catch (IOException e) {
            throw new ConfigException(List.of(path + ": read error: " + e.getMessage()));
        }
        return parse(text, path.toString());
    }

    /**
     * Parses and validates configuration text.
     *
     * @param sourceName prefixes error messages (normally the file path)
     */
    public static NodeConfig parse(String text, String sourceName) throws ConfigException {
        return new Parse(sourceName).run(text);
    }

    /** State for one parse. */
    private static final class Parse {
        private final String source;
        private final List<String> errors = new ArrayList<>();
        // Single-valued keys seen so far (even with invalid values), to detect
        // duplicates and missing required keys.
        private final Set<String> seen = new HashSet<>();
        private int lineNumber;

        private long nodeId;
        private String clusterId = "";
        private HostPort peerListen;
        private HostPort clientListen;
        private Path dataDir;
        private LogLevel logLevel = LogLevel.INFO;
        private long snapshotThreshold = NodeConfig.DEFAULT_SNAPSHOT_THRESHOLD;
        private int logSegmentKib = NodeConfig.DEFAULT_LOG_SEGMENT_KIB;
        private Optional<HostPort> metricsListen = Optional.empty();
        private final List<ClusterMember> members = new ArrayList<>();

        Parse(String source) {
            this.source = source;
        }

        NodeConfig run(String text) throws ConfigException {
            final String[] lines = text.split("\n", -1);
            for (int i = 0; i < lines.length; i++) {
                lineNumber = i + 1;
                parseLine(lines[i]);
            }
            validate();
            if (!errors.isEmpty()) {
                throw new ConfigException(errors);
            }
            return new NodeConfig(
                    nodeId, clusterId, peerListen, clientListen, dataDir, logLevel, members, snapshotThreshold, logSegmentKib, metricsListen);
        }

        private void parseLine(String raw) {
            final int hash = raw.indexOf('#');
            final String line = (hash >= 0 ? raw.substring(0, hash) : raw).strip();
            if (line.isEmpty()) {
                return;
            }
            final int equals = line.indexOf('=');
            if (equals < 0) {
                errorAt("expected 'key = value'");
                return;
            }
            final String key = line.substring(0, equals).strip();
            final String value = line.substring(equals + 1).strip();
            if (key.isEmpty()) {
                errorAt("missing key before '='");
                return;
            }
            if (value.isEmpty()) {
                errorAt("missing value for '" + key + "'");
                return;
            }

            switch (key) {
                case "node_id" -> {
                    if (firstOccurrence(key)) {
                        final Optional<Long> id = Numbers.parseUnsigned(value);
                        if (id.isEmpty() || id.get() == 0) {
                            errorAt("node_id must be a positive integer, got '" + value + "'");
                        } else {
                            nodeId = id.get();
                        }
                    }
                }
                case "cluster_id" -> {
                    if (firstOccurrence(key)) {
                        if (!CLUSTER_ID.matcher(value).matches()) {
                            errorAt("cluster_id must be 1-" + MAX_CLUSTER_ID_LENGTH
                                    + " characters of [A-Za-z0-9._-], got '" + value + "'");
                        } else {
                            clusterId = value;
                        }
                    }
                }
                case "peer_listen" -> {
                    if (firstOccurrence(key)) {
                        peerListen = parseEndpoint(key, value);
                    }
                }
                case "client_listen" -> {
                    if (firstOccurrence(key)) {
                        clientListen = parseEndpoint(key, value);
                    }
                }
                case "data_dir" -> {
                    if (firstOccurrence(key)) {
                        dataDir = Path.of(value);
                    }
                }
                case "log_level" -> {
                    if (firstOccurrence(key)) {
                        LogLevel.parse(value)
                                .ifPresentOrElse(
                                        level -> logLevel = level,
                                        () -> errorAt("log_level must be one of trace, debug,"
                                                + " info, warn, error; got '" + value + "'"));
                    }
                }
                case "snapshot_threshold" -> {
                    if (firstOccurrence(key)) {
                        final Optional<Long> threshold = Numbers.parseUnsigned(value);
                        if (threshold.isEmpty() || threshold.get() == 0 || threshold.get() > MAX_SNAPSHOT_THRESHOLD) {
                            errorAt("snapshot_threshold must be an integer from 1 to " + MAX_SNAPSHOT_THRESHOLD
                                    + ", got '" + value + "'");
                        } else {
                            snapshotThreshold = threshold.get();
                        }
                    }
                }
                case "log_segment_kib" -> {
                    if (firstOccurrence(key)) {
                        final Optional<Long> kib = Numbers.parseUnsigned(value);
                        if (kib.isEmpty() || kib.get() < NodeConfig.MIN_LOG_SEGMENT_KIB || kib.get() > NodeConfig.MAX_LOG_SEGMENT_KIB) {
                            errorAt("log_segment_kib must be an integer from " + NodeConfig.MIN_LOG_SEGMENT_KIB + " to "
                                    + NodeConfig.MAX_LOG_SEGMENT_KIB + ", got '" + value + "'");
                        } else {
                            logSegmentKib = (int) (long) kib.get();
                        }
                    }
                }
                case "metrics_listen" -> {
                    if (firstOccurrence(key)) {
                        final Optional<HostPort> address = HostPort.parse(value);
                        if (address.isEmpty()) {
                            errorAt("metrics_listen must be <host>:<port>, got '" + value + "'");
                        } else {
                            metricsListen = address;
                        }
                    }
                }
                case "member" ->
                        ClusterMember.parse(value)
                                .ifPresentOrElse(
                                        members::add,
                                        () -> errorAt("invalid member '" + value
                                                + "' (expected <id>@<host>:<port> with id > 0)"));
                default -> errorAt("unknown key '" + key + "'");
            }
        }

        private void validate() {
            for (final String key :
                    List.of("node_id", "cluster_id", "peer_listen", "client_listen", "data_dir")) {
                if (!seen.contains(key)) {
                    error("missing required key '" + key + "'");
                }
            }
            if (members.isEmpty()) {
                error("at least one 'member' entry is required");
            }

            final Set<Long> ids = new HashSet<>();
            final Set<String> addresses = new HashSet<>();
            for (final ClusterMember member : members) {
                if (!ids.add(member.id())) {
                    error("duplicate member id " + member.id());
                }
                final String address = member.peerAddress().toString();
                if (!addresses.add(address)) {
                    error("duplicate member address " + address);
                }
            }

            if (nodeId != 0 && !members.isEmpty() && !ids.contains(nodeId)) {
                error("node_id " + nodeId + " is not listed in any 'member' entry");
            }
            if (peerListen != null && peerListen.equals(clientListen)) {
                error("peer_listen and client_listen must be different endpoints");
            }
        }

        private boolean firstOccurrence(String key) {
            if (!seen.add(key)) {
                errorAt("duplicate key '" + key + "'");
                return false;
            }
            return true;
        }

        private HostPort parseEndpoint(String key, String value) {
            final Optional<HostPort> endpoint = HostPort.parse(value);
            if (endpoint.isEmpty()) {
                errorAt("invalid " + key + " '" + value + "' (expected host:port or [ipv6]:port)");
                return null;
            }
            return endpoint.get();
        }

        private void errorAt(String message) {
            errors.add(source + ":" + lineNumber + ": " + message);
        }

        private void error(String message) {
            errors.add(source + ": " + message);
        }
    }
}
