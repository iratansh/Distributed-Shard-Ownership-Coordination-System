package dsoc.tools.admin;

import dsoc.consensus.MembershipAdmin;
import dsoc.consensus.logging.RatisLogging;
import dsoc.core.config.ClusterMember;
import dsoc.core.config.ConfigException;
import dsoc.core.config.ConfigParser;
import dsoc.core.config.NodeConfig;
import dsoc.core.logging.LogLevel;
import dsoc.core.logging.StderrSink;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Path;
import java.util.Optional;
import java.util.logging.LogManager;

/**
 * Operator commands for cluster membership (ROADMAP M9): {@code dsoc-admin --config <path>
 * members | add <id>@<host>:<port> | remove <id>}. Reaches the cluster through the members listed
 * in any node's configuration file. See docs/operations.md.
 */
public final class AdminMain {

    private static final String USAGE =
            """
            Usage: dsoc-admin --config <path> <command>

            Commands:
              members                     List the current Raft group members
              add <id>@<host>:<port>      Add a member (its node must already be running, formatted
                                          with a configuration listing the new member set)
              remove <id>                 Remove a member (then stop its node)

            --config is any node's configuration file; its member list is used to reach the cluster.
            """;

    private AdminMain() {}

    public static void main(String[] args) {
        System.exit(run(args, System.out, System.err));
    }

    static int run(String[] args, PrintStream out, PrintStream err) {
        if (args.length < 3 || !args[0].equals("--config")) {
            err.print(USAGE);
            return 2;
        }
        final String command = args[2];
        final int expected = command.equals("members") ? 3 : 4;
        if (args.length != expected || !(command.equals("members") || command.equals("add") || command.equals("remove"))) {
            err.print(USAGE);
            return 2;
        }
        final NodeConfig config;
        try {
            config = ConfigParser.load(Path.of(args[1]));
        } catch (ConfigException e) {
            e.errors().forEach(err::println);
            return 1;
        }
        RatisLogging.install(new StderrSink(), LogLevel.ERROR, "dsoc-admin");
        // Ratis's shaded gRPC logs through java.util.logging; a command-line tool shows only its own output.
        LogManager.getLogManager().reset();
        try (MembershipAdmin admin = new MembershipAdmin(config)) {
            switch (command) {
                case "members" -> admin.members().forEach(out::println);
                case "add" -> {
                    final Optional<ClusterMember> member = ClusterMember.parse(args[3]);
                    if (member.isEmpty()) {
                        err.println("expected <id>@<host>:<port>, got '" + args[3] + "'");
                        return 2;
                    }
                    out.println(admin.add(member.get()) ? "added " + member.get() : member.get() + " is already a member");
                }
                default -> {
                    final long id;
                    try {
                        id = Long.parseLong(args[3]);
                    } catch (NumberFormatException e) {
                        err.println("expected a node ID, got '" + args[3] + "'");
                        return 2;
                    }
                    out.println(admin.remove(id) ? "removed " + id : id + " is not a member");
                }
            }
            return 0;
        } catch (IOException | RuntimeException e) {
            err.println("failed: " + e.getMessage());
            return 1;
        }
    }
}
