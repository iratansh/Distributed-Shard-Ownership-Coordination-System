package dsoc.observability;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.DoubleSupplier;

/** Renders a {@link Metrics} registry in the Prometheus text exposition format, version 0.0.4. */
public final class PrometheusText {

    public static final String CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8";

    private PrometheusText() {}

    public static String render(Metrics metrics) {
        final StringBuilder out = new StringBuilder();
        for (final Metrics.Family family : metrics.families()) {
            header(out, family.name(), family.help(), family.type().name().toLowerCase(java.util.Locale.ROOT));
            for (final Map.Entry<Map<String, String>, Object> series : family.series().entrySet()) {
                switch (family.type()) {
                    case COUNTER -> sample(out, family.name(), series.getKey(), (double) ((Metrics.Counter) series.getValue()).value());
                    case GAUGE -> sample(out, family.name(), series.getKey(), ((DoubleSupplier) series.getValue()).getAsDouble());
                    case HISTOGRAM -> histogram(out, family.name(), series.getKey(), (Metrics.Histogram) series.getValue());
                }
            }
        }
        // Collected metrics, grouped by name.
        final Map<String, List<String>> collected = new LinkedHashMap<>();
        final Map<String, String> headers = new LinkedHashMap<>();
        for (final Metrics.Collector collector : metrics.collectors()) {
            collector.collect(new Metrics.Sink() {
                @Override
                public void gauge(String name, String help, Map<String, String> labels, double value) {
                    add(name, help, "gauge", labels, value);
                }

                @Override
                public void counter(String name, String help, Map<String, String> labels, double value) {
                    add(name, help, "counter", labels, value);
                }

                private void add(String name, String help, String type, Map<String, String> labels, double value) {
                    final String metric = sanitize(name);
                    headers.putIfAbsent(metric, type + "\u0000" + help);
                    final StringBuilder line = new StringBuilder();
                    sample(line, metric, labels, value);
                    collected.computeIfAbsent(metric, m -> new ArrayList<>()).add(line.toString());
                }
            });
        }
        for (final Map.Entry<String, List<String>> entry : collected.entrySet()) {
            final String[] typeAndHelp = headers.get(entry.getKey()).split("\u0000", 2);
            header(out, entry.getKey(), typeAndHelp[1], typeAndHelp[0]);
            entry.getValue().forEach(out::append);
        }
        return out.toString();
    }

    /** Replaces characters Prometheus does not allow in metric names. */
    public static String sanitize(String name) {
        final String cleaned = name.replaceAll("[^a-zA-Z0-9_:]", "_");
        return cleaned.isEmpty() || Character.isDigit(cleaned.charAt(0)) ? "_" + cleaned : cleaned;
    }

    private static void header(StringBuilder out, String name, String help, String type) {
        out.append("# HELP ").append(name).append(' ').append(help.replace("\\", "\\\\").replace("\n", "\\n")).append('\n');
        out.append("# TYPE ").append(name).append(' ').append(type).append('\n');
    }

    private static void histogram(StringBuilder out, String name, Map<String, String> labels, Metrics.Histogram histogram) {
        final double[] bounds = histogram.bounds();
        final long[] cumulative = histogram.cumulative();
        for (int i = 0; i <= bounds.length; i++) {
            final Map<String, String> withLe = new TreeMap<>(labels);
            withLe.put("le", i < bounds.length ? number(bounds[i]) : "+Inf");
            sample(out, name + "_bucket", withLe, (double) cumulative[i]);
        }
        sample(out, name + "_sum", labels, histogram.sum());
        sample(out, name + "_count", labels, (double) histogram.count());
    }

    private static void sample(StringBuilder out, String name, Map<String, String> labels, double value) {
        out.append(name);
        if (!labels.isEmpty()) {
            out.append('{');
            boolean first = true;
            for (final Map.Entry<String, String> label : new TreeMap<>(labels).entrySet()) {
                if (!first) {
                    out.append(',');
                }
                first = false;
                out.append(label.getKey()).append("=\"")
                        .append(label.getValue().replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n"))
                        .append('"');
            }
            out.append('}');
        }
        out.append(' ').append(number(value)).append('\n');
    }

    private static String number(double value) {
        if (Double.isNaN(value)) {
            return "NaN";
        }
        if (Double.isInfinite(value)) {
            return value > 0 ? "+Inf" : "-Inf";
        }
        if (value == Math.rint(value) && Math.abs(value) < 1e15) {
            return Long.toString((long) value);
        }
        return Double.toString(value);
    }
}
