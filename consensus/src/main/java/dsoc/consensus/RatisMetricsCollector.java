package dsoc.consensus;

import dsoc.observability.Metrics;
import dsoc.observability.PrometheusText;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.metrics.MetricRegistries;
import org.apache.ratis.metrics.RatisMetricRegistry;
import org.apache.ratis.metrics.impl.RatisMetricRegistryImpl;
import org.apache.ratis.thirdparty.com.codahale.metrics.Counter;
import org.apache.ratis.thirdparty.com.codahale.metrics.Gauge;
import org.apache.ratis.thirdparty.com.codahale.metrics.Metric;
import org.apache.ratis.thirdparty.com.codahale.metrics.Snapshot;
import org.apache.ratis.thirdparty.com.codahale.metrics.Timer;

/**
 * Exports Ratis's own metrics (ROADMAP M10): every registry in Ratis's per-JVM {@link
 * MetricRegistries}, which Ratis owns. Gauges and counters are exported as they are; timers as
 * their count and the mean and quantiles of Ratis's sliding window, in seconds. Names are
 * prefixed {@code ratis_} and sanitized.
 *
 * <p>Read-only; collected at scrape time on the metrics server's thread.
 */
public final class RatisMetricsCollector implements Metrics.Collector {

    @Override
    public void collect(Metrics.Sink sink) {
        for (final RatisMetricRegistry registry : MetricRegistries.global().getMetricRegistries()) {
            if (!(registry instanceof RatisMetricRegistryImpl impl)) {
                continue;
            }
            final String prefix = "ratis_" + registry.getMetricRegistryInfo().getPrefix() + "_";
            for (final Map.Entry<String, Metric> entry : impl.getDropWizardMetricRegistry().getMetrics().entrySet()) {
                final String name = PrometheusText.sanitize(prefix + entry.getKey());
                switch (entry.getValue()) {
                    case Gauge<?> gauge -> {
                        if (gauge.getValue() instanceof Number number) {
                            sink.gauge(name, "Ratis gauge " + entry.getKey(), Map.of(), number.doubleValue());
                        }
                    }
                    case Counter counter -> sink.counter(name + "_total", "Ratis counter " + entry.getKey(), Map.of(),
                            (double) counter.getCount());
                    case Timer timer -> {
                        final Snapshot snapshot = timer.getSnapshot();
                        final String help = "Ratis timer " + entry.getKey() + " (sliding window), seconds";
                        sink.counter(name + "_count", help, Map.of(), (double) timer.getCount());
                        sink.gauge(name + "_seconds", help, Map.of("quantile", "mean"), seconds(snapshot.getMean()));
                        sink.gauge(name + "_seconds", help, Map.of("quantile", "0.5"), seconds(snapshot.getMedian()));
                        sink.gauge(name + "_seconds", help, Map.of("quantile", "0.99"), seconds(snapshot.get99thPercentile()));
                    }
                    default -> {
                        // Meters and histograms: not used by the metrics we rely on.
                    }
                }
            }
        }
    }

    private static double seconds(double nanos) {
        return nanos / TimeUnit.SECONDS.toNanos(1);
    }
}
