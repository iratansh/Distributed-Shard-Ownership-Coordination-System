package dsoc.tools.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class AdminMainTest {

    @TempDir
    Path dir;

    private final ByteArrayOutputStream out = new ByteArrayOutputStream();
    private final ByteArrayOutputStream err = new ByteArrayOutputStream();

    private int run(String... args) {
        return AdminMain.run(args, new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "members", "--config x", "--config x frobnicate", "--config x add", "--config x members extra"})
    void badUsageExitsWithTwo(String args) {
        assertEquals(2, run(args.isEmpty() ? new String[0] : args.split(" ")));
        assertTrue(err.toString(StandardCharsets.UTF_8).contains("Usage: dsoc-admin"));
    }

    @Test
    void anUnreadableConfigurationExitsWithOne() {
        assertEquals(1, run("--config", dir.resolve("missing.conf").toString(), "members"));
    }

    @Test
    void badArgumentsExitWithTwo() throws Exception {
        final Path config = dir.resolve("node.conf");
        Files.writeString(config, """
                node_id = 1
                cluster_id = test
                peer_listen = 127.0.0.1:7001
                client_listen = 127.0.0.1:8001
                data_dir = /tmp/unused
                member = 1@127.0.0.1:7001
                """);
        assertEquals(2, run("--config", config.toString(), "add", "not-a-member"));
        assertEquals(2, run("--config", config.toString(), "remove", "four"));
    }
}
