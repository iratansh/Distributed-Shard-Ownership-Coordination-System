package dsoc.node;

import dsoc.core.config.ClusterMember;
import dsoc.core.config.ConfigException;
import dsoc.core.config.ConfigParser;
import dsoc.core.config.NodeConfig;
import dsoc.core.logging.LogLevel;
import dsoc.core.logging.LogSink;
import dsoc.core.logging.Logger;
import dsoc.core.logging.StderrSink;
import java.nio.file.Path;

/** Entry point for a cluster node: {@code dsoc-node --config <path>}. */
public final class Main {

    private static final String USAGE =
            """
            Usage: dsoc-node --config <path>

            Options:
              --config <path>  Node configuration file (see docs/configuration.md)
              -h, --help       Show this help
            """;

    private Main() {}

    public static void main(String[] args) {
        System.exit(run(args));
    }

    static int run(String[] args) {
        Path configPath = null;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "-h", "--help" -> {
                    System.out.print(USAGE);
                    return 0;
                }
                case "--config" -> {
                    if (i + 1 >= args.length) {
                        System.err.print(USAGE);
                        return 2;
                    }
                    configPath = Path.of(args[++i]);
                }
                default -> {
                    System.err.print(USAGE);
                    return 2;
                }
            }
        }
        if (configPath == null) {
            System.err.print(USAGE);
            return 2;
        }

        final LogSink sink = new StderrSink();
        final Logger bootstrapLog = new Logger(sink, LogLevel.INFO, "dsoc-node");

        final NodeConfig config;
        try {
            config = ConfigParser.load(configPath);
        } catch (ConfigException e) {
            e.errors().forEach(message -> bootstrapLog.error("{}", message));
            return 1;
        }

        final Logger log = new Logger(sink, config.logLevel(), "node" + config.nodeId());
        log.info("loaded configuration from {}", configPath);
        log.info(
                "cluster_id={} peer_listen={} client_listen={} data_dir={}",
                config.clusterId(),
                config.peerListen(),
                config.clientListen(),
                config.dataDir());
        for (final ClusterMember member : config.members()) {
            log.info(
                    "member id={} peer_address={}{}",
                    member.id(),
                    member.peerAddress(),
                    member.id() == config.nodeId() ? " (self)" : "");
        }

        // The node runtime (networking, membership, consensus) arrives in later
        // milestones. For now the binary validates configuration and exits.
        log.warn("node runtime not implemented yet; exiting");
        return 0;
    }
}
