package dsoc.tools.load;

import com.google.protobuf.ByteString;
import dsoc.client.DsocClient;
import dsoc.client.DsocException;
import dsoc.core.config.HostPort;
import java.io.IOException;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.LogManager;

/**
 * A closed-loop load generator for the client API (ROADMAP M10): {@code --clients} threads, each
 * with its own {@link DsocClient}, issue the next operation as soon as the previous completes.
 *
 * <p>Every latency after the warm-up is recorded exactly (no histogram buckets), so the reported
 * p50/p95/p99/p99.9 are exact for the run. Closed-loop clients slow down when the server does, so
 * these are latencies at a given concurrency, not at a fixed arrival rate (coordinated omission).
 *
 * <p>With {@code --metrics}, node metrics are scraped before and after the measured window, and
 * mean per-request times are reported by stage: on the node, waiting for Ratis, and applying.
 *
 * <p>Usage: {@code dsoc-load --cluster-id ID --nodes 1@host:port,2@host:port[,...] [--clients 8]
 * [--duration 30] [--warmup 5] [--mix write=60,read=30,cas=10] [--keys 1000] [--value-bytes 100]
 * [--metrics http://host:9100/metrics,...] [--label TEXT] [--out results.tsv]}
 */
public final class LoadMain {

    enum Op {
        WRITE,
        READ,
        CAS
    }

    /** Parsed options. */
    record Options(
            String clusterId,
            Map<Long, InetSocketAddress> nodes,
            int clients,
            Duration duration,
            Duration warmup,
            Map<Op, Integer> mix,
            int keys,
            int valueBytes,
            List<URI> metrics,
            String label,
            Optional<Path> out) {}

    /** Latencies of one operation kind, in nanoseconds. Owned by one client thread. */
    private static final class Samples {
        long[] values = new long[1 << 16];
        int size;
        long errors;

        void add(long nanos) {
            if (size == values.length) {
                values = Arrays.copyOf(values, size * 2);
            }
            values[size++] = nanos;
        }
    }

    private LoadMain() {}

    public static void main(String[] args) throws Exception {
        LogManager.getLogManager().reset(); // Only our own output.
        final Options options;
        try {
            options = parse(args);
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.exit(2);
            return;
        }
        System.exit(run(options, System.out));
    }

    static Options parse(String[] args) {
        final Map<String, String> values = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (!args[i].startsWith("--") || i + 1 >= args.length) {
                throw new IllegalArgumentException("usage: dsoc-load --cluster-id ID --nodes 1@host:port,... [options]");
            }
            values.put(args[i].substring(2), args[++i]);
        }
        final String clusterId = require(values, "cluster-id");
        final Map<Long, InetSocketAddress> nodes = new TreeMap<>();
        for (final String node : require(values, "nodes").split(",", -1)) {
            final int at = node.indexOf('@');
            final Optional<HostPort> address = at < 0 ? Optional.empty() : HostPort.parse(node.substring(at + 1));
            if (address.isEmpty()) {
                throw new IllegalArgumentException("--nodes entries are <id>@<host>:<port>, got '" + node + "'");
            }
            nodes.put(Long.parseLong(node.substring(0, at)), new InetSocketAddress(address.get().host(), address.get().port()));
        }
        final Map<Op, Integer> mix = new HashMap<>();
        for (final String part : values.getOrDefault("mix", "write=60,read=30,cas=10").split(",", -1)) {
            final int eq = part.indexOf('=');
            mix.put(Op.valueOf(part.substring(0, eq).toUpperCase(Locale.ROOT)), Integer.parseInt(part.substring(eq + 1)));
        }
        final List<URI> metrics = new ArrayList<>();
        if (values.containsKey("metrics")) {
            for (final String uri : values.get("metrics").split(",", -1)) {
                metrics.add(URI.create(uri));
            }
        }
        return new Options(
                clusterId,
                nodes,
                Integer.parseInt(values.getOrDefault("clients", "8")),
                Duration.ofSeconds(Long.parseLong(values.getOrDefault("duration", "30"))),
                Duration.ofSeconds(Long.parseLong(values.getOrDefault("warmup", "5"))),
                mix,
                Integer.parseInt(values.getOrDefault("keys", "1000")),
                Integer.parseInt(values.getOrDefault("value-bytes", "100")),
                metrics,
                values.getOrDefault("label", ""),
                Optional.ofNullable(values.get("out")).map(Path::of));
    }

    private static String require(Map<String, String> values, String key) {
        final String value = values.get(key);
        if (value == null) {
            throw new IllegalArgumentException("--" + key + " is required");
        }
        return value;
    }

    static int run(Options options, PrintStream out) throws Exception {
        final AtomicBoolean measuring = new AtomicBoolean();
        final AtomicBoolean stop = new AtomicBoolean();
        final List<Map<Op, Samples>> perClient = new ArrayList<>();
        final List<Thread> threads = new ArrayList<>();
        final CountDownLatch ready = new CountDownLatch(options.clients());
        final int totalWeight = options.mix().values().stream().mapToInt(Integer::intValue).sum();
        for (int c = 0; c < options.clients(); c++) {
            final Map<Op, Samples> samples = new HashMap<>();
            for (final Op op : Op.values()) {
                samples.put(op, new Samples());
            }
            perClient.add(samples);
            final int clientNumber = c;
            threads.add(Thread.ofPlatform().name("load-" + c).start(() -> {
                final SplittableRandom random = new SplittableRandom(clientNumber);
                final ByteString value = ByteString.copyFrom(new byte[options.valueBytes()]);
                final Map<String, Long> revisions = new HashMap<>();
                try (DsocClient client = new DsocClient(options.clusterId(), options.nodes(), DsocClient.Options.DEFAULTS)) {
                    client.write("load-warm-" + clientNumber, "x"); // Opens the session.
                    ready.countDown();
                    while (!stop.get()) {
                        final Op op = pick(options.mix(), totalWeight, random);
                        final String key = "k" + random.nextInt(options.keys());
                        final long started = System.nanoTime();
                        boolean ok = true;
                        try {
                            switch (op) {
                                case WRITE -> revisions.put(key, client.write(key, value));
                                case READ -> client.read(key);
                                case CAS -> revisions.put(key, client.compareAndSet(key, revisions.getOrDefault(key, 0L), value).revision());
                            }
                        } catch (DsocException e) {
                            ok = false;
                        }
                        final long elapsed = System.nanoTime() - started;
                        if (measuring.get()) {
                            final Samples s = samples.get(op);
                            if (ok) {
                                s.add(elapsed);
                            } else {
                                s.errors++;
                            }
                        }
                    }
                } catch (DsocException e) {
                    ready.countDown();
                }
            }));
        }
        ready.await();
        Thread.sleep(options.warmup().toMillis());
        final Map<String, Double> before = scrape(options.metrics());
        final long start = System.nanoTime();
        measuring.set(true);
        Thread.sleep(options.duration().toMillis());
        measuring.set(false);
        final double seconds = (System.nanoTime() - start) / 1e9;
        final Map<String, Double> after = scrape(options.metrics());
        stop.set(true);
        for (final Thread thread : threads) {
            thread.join();
        }
        report(options, perClient, seconds, before, after, out);
        return 0;
    }

    private static Op pick(Map<Op, Integer> mix, int total, SplittableRandom random) {
        int roll = random.nextInt(total);
        for (final Op op : Op.values()) {
            roll -= mix.getOrDefault(op, 0);
            if (roll < 0) {
                return op;
            }
        }
        return Op.WRITE;
    }

    private static void report(
            Options options, List<Map<Op, Samples>> perClient, double seconds,
            Map<String, Double> before, Map<String, Double> after, PrintStream out) throws IOException {
        final StringBuilder tsv = new StringBuilder();
        out.printf(Locale.ROOT, "%s clients=%d duration=%.1fs mix=%s keys=%d value=%dB%n",
                options.label(), options.clients(), seconds, options.mix(), options.keys(), options.valueBytes());
        out.printf(Locale.ROOT, "%-6s %10s %8s %8s %8s %8s %8s %8s %8s%n",
                "op", "ops/s", "errors", "p50 ms", "p95 ms", "p99 ms", "p99.9 ms", "max ms", "mean ms");
        long allOps = 0;
        for (final Op op : Op.values()) {
            int total = 0;
            long errors = 0;
            for (final Map<Op, Samples> client : perClient) {
                total += client.get(op).size;
                errors += client.get(op).errors;
            }
            if (total == 0) {
                continue;
            }
            final long[] all = new long[total];
            int offset = 0;
            for (final Map<Op, Samples> client : perClient) {
                final Samples s = client.get(op);
                System.arraycopy(s.values, 0, all, offset, s.size);
                offset += s.size;
            }
            Arrays.sort(all);
            allOps += total;
            final double mean = Arrays.stream(all).average().orElse(0) / 1e6;
            final String line = String.format(Locale.ROOT, "%-6s %10.0f %8d %8.3f %8.3f %8.3f %8.3f %8.3f %8.3f",
                    op.name().toLowerCase(Locale.ROOT), total / seconds, errors,
                    ms(all, 0.50), ms(all, 0.95), ms(all, 0.99), ms(all, 0.999), all[all.length - 1] / 1e6, mean);
            out.println(line);
            tsv.append(options.label()).append('\t').append(options.clients()).append('\t').append(line.trim().replaceAll(" +", "\t")).append('\n');
        }
        out.printf(Locale.ROOT, "total  %10.0f ops/s%n", allOps / seconds);
        if (!after.isEmpty()) {
            out.println("mean time per request on the nodes (ms), from metrics deltas:");
            for (final String stage : List.of(
                    "dsoc_client_request_seconds{op=\"write\"}",
                    "dsoc_client_request_seconds{op=\"read\"}",
                    "dsoc_raft_request_seconds{kind=\"command\"}",
                    "dsoc_raft_request_seconds{kind=\"read\"}",
                    "dsoc_statemachine_apply_seconds")) {
                final double count = delta(before, after, stage, "_count");
                if (count > 0) {
                    out.printf(Locale.ROOT, "  %-45s %8.3f  (%.0f requests)%n", stage,
                            1000 * delta(before, after, stage, "_sum") / count, count);
                }
            }
        }
        if (options.out().isPresent()) {
            Files.writeString(options.out().get(), tsv.toString(), StandardCharsets.UTF_8,
                    java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
        }
    }

    private static double ms(long[] sorted, double quantile) {
        final int index = (int) Math.min(sorted.length - 1, Math.ceil(quantile * sorted.length) - 1);
        return sorted[Math.max(0, index)] / 1e6;
    }

    /** Sum over nodes of (after - before) for a histogram's _sum or _count series. */
    private static double delta(Map<String, Double> before, Map<String, Double> after, String series, String suffix) {
        final int brace = series.indexOf('{');
        final String key = brace < 0 ? series + suffix : series.substring(0, brace) + suffix + series.substring(brace);
        return after.getOrDefault(key, 0.0) - before.getOrDefault(key, 0.0);
    }

    /** Scrapes every endpoint and sums the samples by series name across nodes. */
    private static Map<String, Double> scrape(List<URI> endpoints) {
        final Map<String, Double> sums = new HashMap<>();
        if (endpoints.isEmpty()) {
            return sums;
        }
        final HttpClient http = HttpClient.newHttpClient();
        for (final URI endpoint : endpoints) {
            try {
                final String body = http.send(HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(5)).build(),
                        HttpResponse.BodyHandlers.ofString()).body();
                for (final String line : body.lines().toList()) {
                    if (line.startsWith("#") || line.isBlank()) {
                        continue;
                    }
                    final int space = line.lastIndexOf(' ');
                    sums.merge(line.substring(0, space), Double.parseDouble(line.substring(space + 1)), Double::sum);
                }
            } catch (IOException | RuntimeException e) {
                System.err.println("could not scrape " + endpoint + ": " + e.getMessage());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return sums;
            }
        }
        return sums;
    }
}
