package dsoc.chaos.cluster;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Runs {@code docker} CLI commands. Stateless; thread-safe. */
final class Docker {

    record Result(int exitCode, String output) {
        boolean ok() {
            return exitCode == 0;
        }
    }

    private Docker() {}

    /** Whether a Docker daemon is reachable. */
    static boolean available() {
        try {
            return run(30, "version", "--format", "{{.Server.Version}}").ok();
        } catch (IOException e) {
            return false;
        }
    }

    /** Runs {@code docker args...}; returns its exit code and combined output. */
    static Result run(long timeoutSeconds, String... args) throws IOException {
        final List<String> command = new ArrayList<>(args.length + 1);
        command.add("docker");
        command.addAll(List.of(args));
        final Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        final ByteArrayOutputStream output = new ByteArrayOutputStream();
        final Thread reader = Thread.ofVirtual().start(() -> {
            try (InputStream in = process.getInputStream()) {
                in.transferTo(output);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
        try {
            if (!process.waitFor(timeoutSeconds, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                throw new IOException("timed out after " + timeoutSeconds + " s: " + String.join(" ", command));
            }
            reader.join();
        } catch (InterruptedException e) {
            process.destroyForcibly();
            Thread.currentThread().interrupt();
            throw new IOException("interrupted: " + String.join(" ", command), e);
        }
        return new Result(process.exitValue(), output.toString(StandardCharsets.UTF_8).trim());
    }

    /** Like {@link #run}, but fails unless the command succeeds; returns its output. */
    static String check(long timeoutSeconds, String... args) throws IOException {
        final Result result = run(timeoutSeconds, args);
        if (!result.ok()) {
            throw new IOException("docker " + String.join(" ", args) + " failed (" + result.exitCode() + "): " + result.output());
        }
        return result.output();
    }
}
