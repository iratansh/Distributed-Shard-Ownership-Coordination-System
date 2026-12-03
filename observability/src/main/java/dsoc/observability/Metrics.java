package dsoc.observability;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.DoubleSupplier;

/**
 * A registry of metrics (ROADMAP M10). Counters, gauges and histograms are created once and
 * updated on hot paths without locks; collectors add metrics computed at scrape time (JVM, Raft).
 * Rendered by {@link PrometheusText}.
 *
 * <p>Pass a registry explicitly to the components that record into it; there is no global one.
 * {@link #NOOP} discards everything, for tests and tools.
 *
 * <p>Thread-safe.
 */
public final class Metrics {

    /** Latency buckets in seconds: 50 µs to 10 s, roughly ×2 apart. */
    private static final double[] LATENCY_BUCKETS = {
        0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10
    };

    /** A registry whose metrics record nothing and render nothing. */
    public static final Metrics NOOP = new Metrics(false);

    /** Adds metrics computed at scrape time. */
    @FunctionalInterface
    public interface Collector {
        void collect(Sink sink);
    }

    /** Where collectors write. */
    public interface Sink {
        void gauge(String name, String help, Map<String, String> labels, double value);

        void counter(String name, String help, Map<String, String> labels, double value);
    }

    /** Monotonically increasing count. */
    public static final class Counter {
        private final LongAdder value = new LongAdder();

        public void inc() {
            value.increment();
        }

        public void add(long amount) {
            value.add(amount);
        }

        public long value() {
            return value.sum();
        }
    }

    /** Observations counted in cumulative buckets, with their sum (Prometheus histogram). */
    public static final class Histogram {
        private final double[] bounds;
        private final LongAdder[] buckets;
        private final LongAdder count = new LongAdder();
        private final DoubleAdder sum = new DoubleAdder();

        Histogram(double[] bounds) {
            this.bounds = bounds.clone();
            this.buckets = new LongAdder[bounds.length];
            for (int i = 0; i < bounds.length; i++) {
                buckets[i] = new LongAdder();
            }
        }

        /** Records a duration. */
        public void observeNanos(long nanos) {
            observe(nanos / 1e9);
        }

        public void observe(double value) {
            count.increment();
            sum.add(value);
            for (int i = 0; i < bounds.length; i++) {
                if (value <= bounds[i]) {
                    buckets[i].increment();
                    return;
                }
            }
        }

        public long count() {
            return count.sum();
        }

        public double sum() {
            return sum.sum();
        }

        /** Cumulative counts per upper bound (the last entry is +Inf). */
        long[] cumulative() {
            final long[] cumulative = new long[bounds.length + 1];
            long running = 0;
            for (int i = 0; i < bounds.length; i++) {
                running += buckets[i].sum();
                cumulative[i] = running;
            }
            cumulative[bounds.length] = count.sum();
            return cumulative;
        }

        double[] bounds() {
            return bounds.clone();
        }
    }

    enum Type {
        COUNTER,
        GAUGE,
        HISTOGRAM
    }

    /** One metric name: its type, help text, and one series per label set. */
    record Family(String name, String help, Type type, Map<Map<String, String>, Object> series) {}

    private final boolean enabled;
    private final Map<String, Family> families = new LinkedHashMap<>(); // Guarded by this.
    private final List<Collector> collectors = new ArrayList<>(); // Guarded by this.

    public Metrics() {
        this(true);
    }

    private Metrics(boolean enabled) {
        this.enabled = enabled;
    }

    public Counter counter(String name, String help, Map<String, String> labels) {
        return (Counter) series(name, help, Type.COUNTER, labels, Counter::new);
    }

    public Counter counter(String name, String help) {
        return counter(name, help, Map.of());
    }

    public Histogram histogram(String name, String help, Map<String, String> labels) {
        return (Histogram) series(name, help, Type.HISTOGRAM, labels, () -> new Histogram(LATENCY_BUCKETS));
    }

    public Histogram histogram(String name, String help) {
        return histogram(name, help, Map.of());
    }

    /** A gauge read at scrape time. */
    public void gauge(String name, String help, Map<String, String> labels, DoubleSupplier value) {
        series(name, help, Type.GAUGE, labels, () -> value);
    }

    public synchronized void addCollector(Collector collector) {
        if (enabled) {
            collectors.add(Objects.requireNonNull(collector));
        }
    }

    synchronized List<Family> families() {
        return List.copyOf(families.values());
    }

    synchronized List<Collector> collectors() {
        return List.copyOf(collectors);
    }

    boolean enabled() {
        return enabled;
    }

    private synchronized Object series(
            String name, String help, Type type, Map<String, String> labels, java.util.function.Supplier<Object> create) {
        if (!name.matches("[a-zA-Z_:][a-zA-Z0-9_:]*")) {
            throw new IllegalArgumentException("invalid metric name: " + name);
        }
        if (!enabled) {
            return create.get(); // Recorded into, never rendered.
        }
        final Family family = families.computeIfAbsent(name, n -> new Family(n, help, type, new LinkedHashMap<>()));
        if (family.type() != type) {
            throw new IllegalArgumentException(name + " is already a " + family.type());
        }
        return family.series().computeIfAbsent(new TreeMap<>(labels), l -> create.get());
    }
}
