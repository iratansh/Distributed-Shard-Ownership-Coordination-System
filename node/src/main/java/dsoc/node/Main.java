package dsoc.node;

import dsoc.consensus.logging.RatisLogging;
import dsoc.core.config.ClusterMember;
import dsoc.core.config.ConfigException;
import dsoc.core.config.ConfigParser;
import dsoc.core.config.NodeConfig;
import dsoc.core.logging.LogLevel;
import dsoc.core.logging.LogSink;
import dsoc.core.logging.Logger;
import dsoc.core.logging.StderrSink;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

/** Entry point for a cluster node: {@code dsoc-node --config <path> [--format]}. */
public final class Main {

    private static final String USAGE =
            """
            Usage: dsoc-node --config <path> [--format]

            Options:
              --config <path>  Node configuration file (see docs/configuration.md)
              --format         Create this node's Raft storage. Use only on the first start
                               of a node joining a brand-new cluster (see docs/consensus.md).
              -h, --help       Show this help

            Runs until SIGTERM or SIGINT, then shuts down cleanly. Exits with status 70 if
            this node's Raft member stops on its own (for example after a disk error), so
            that a supervisor can restart it, and with status 78 if this node was removed
            from the group (do not restart it). See docs/operations.md.
            """;

    /** Exit status when the Raft member stopped without a shutdown request (EX_SOFTWARE). */
    static final int EXIT_MEMBER_FAILED = 70;

    /** Exit status when this node was removed from the group: do not restart it (EX_CONFIG). */
    static final int EXIT_REMOVED = 78;

    private Main() {}

    public static void main(String[] args) {
        System.exit(run(args));
    }

    static int run(String[] args) {
        Path configPath = null;
        boolean format = false;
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
                case "--format" -> format = true;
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

        final String component = "node" + config.nodeId();
        final Logger log = new Logger(sink, config.logLevel(), component);
        RatisLogging.install(sink, config.logLevel(), component);
        logConfiguration(log, configPath, config);

        final NodeRuntime runtime;
        try {
            runtime = NodeRuntime.start(config, format, log);
        } catch (IOException | RuntimeException e) {
            log.error("failed to start: {}", e.getMessage());
            return 1;
        }

        // SIGTERM/SIGINT run the shutdown hook, which stops the node. The JVM then exits with
        // 128 + signal number (143 for SIGTERM), as is conventional.
        final CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            runtime.close();
            stopped.countDown();
        }, "dsoc-shutdown"));

        // A node whose Raft member has stopped is a zombie: alive, but no longer in the cluster.
        // Exit instead, so that a supervisor restarts it and Ratis recovers it from storage.
        final AtomicReference<String> failure = new AtomicReference<>();
        // The callback cannot throw, so there is no failure to observe on the returned future.
        var _ = runtime.failed().thenAccept(reason -> {
            failure.set(reason);
            stopped.countDown();
        });
        try {
            stopped.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (failure.get() != null) {
            final boolean removed = runtime.removedFromGroup();
            if (removed) {
                log.error("exiting: this node was removed from the group; stop it and clear its storage, do not restart it");
            } else {
                log.error("exiting: {}", failure.get());
            }
            runtime.close();
            return removed ? EXIT_REMOVED : EXIT_MEMBER_FAILED;
        }
        return 0;
    }

    private static void logConfiguration(Logger log, Path configPath, NodeConfig config) {
        log.info("loaded configuration from {}", configPath);
        log.info(
                "cluster_id={} peer_listen={} client_listen={} data_dir={} snapshot_threshold={}",
                config.clusterId(),
                config.peerListen(),
                config.clientListen(),
                config.dataDir(),
                config.snapshotThreshold());
        for (final ClusterMember member : config.members()) {
            log.info(
                    "member id={} peer_address={}{}",
                    member.id(),
                    member.peerAddress(),
                    member.id() == config.nodeId() ? " (self)" : "");
        }
    }
}
