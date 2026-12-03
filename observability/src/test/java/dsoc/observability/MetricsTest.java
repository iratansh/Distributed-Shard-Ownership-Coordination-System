package dsoc.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Map;
import org.junit.jupiter.api.Test;

class MetricsTest {

    @Test
    void countersAndHistogramsRenderInThePrometheusTextFormat() {
        final Metrics metrics = new Metrics();
        final Metrics.Counter writes = metrics.counter("dsoc_requests_total", "Requests", Map.of("op", "write"));
        writes.add(3);
        assertSame(writes, metrics.counter("dsoc_requests_total", "Requests", Map.of("op", "write")));
        final Metrics.Histogram latency = metrics.histogram("dsoc_latency_seconds", "Latency");
        latency.observeNanos(70_000);      // 70 µs
        latency.observeNanos(3_000_000);   // 3 ms
        latency.observe(20);               // beyond the last bucket
        metrics.gauge("dsoc_depth", "Depth", Map.of(), () -> 7);

        final String text = PrometheusText.render(metrics);
        assertTrue(text.contains("# TYPE dsoc_requests_total counter\ndsoc_requests_total{op=\"write\"} 3\n"), text);
        assertTrue(text.contains("dsoc_latency_seconds_bucket{le=\"5.0E-5\"} 0\n"), text);
        assertTrue(text.contains("dsoc_latency_seconds_bucket{le=\"1.0E-4\"} 1\n"), text);
        assertTrue(text.contains("dsoc_latency_seconds_bucket{le=\"0.005\"} 2\n"), text);
        assertTrue(text.contains("dsoc_latency_seconds_bucket{le=\"10\"} 2\n"), text);
        assertTrue(text.contains("dsoc_latency_seconds_bucket{le=\"+Inf\"} 3\n"), text);
        assertTrue(text.contains("dsoc_latency_seconds_count 3\n"), text);
        assertTrue(text.contains("# TYPE dsoc_depth gauge\ndsoc_depth 7\n"), text);
    }

    @Test
    void collectorsAndLabelsAreEscapedAndNamesSanitized() {
        final Metrics metrics = new Metrics();
        metrics.addCollector(sink -> sink.gauge("ratis.log.flush-time", "Flush", Map.of("peer", "a\"b"), 1.5));
        final String text = PrometheusText.render(metrics);
        assertTrue(text.contains("ratis_log_flush_time{peer=\"a\\\"b\"} 1.5\n"), text);
        assertThrows(IllegalArgumentException.class, () -> metrics.counter("bad name", "x"));
        metrics.histogram("dsoc_requests", "x");
        assertThrows(IllegalArgumentException.class, () -> metrics.counter("dsoc_requests", "x"), "one type per name");
    }

    @Test
    void theNoopRegistryRecordsButRendersNothing() {
        Metrics.NOOP.counter("dsoc_x_total", "x").inc();
        Metrics.NOOP.addCollector(new JvmMetrics());
        assertEquals("", PrometheusText.render(Metrics.NOOP));
    }

    @Test
    void theServerServesMetricsAndJvmMetricsAreReported() throws Exception {
        final Metrics metrics = new Metrics();
        metrics.counter("dsoc_up_total", "Up").inc();
        metrics.addCollector(new JvmMetrics());
        try (MetricsServer server = MetricsServer.start(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), metrics)) {
            final HttpResponse<String> response = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.address().getPort() + "/metrics")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(200, response.statusCode());
            assertTrue(response.headers().firstValue("Content-Type").orElse("").startsWith("text/plain; version=0.0.4"));
            assertTrue(response.body().contains("dsoc_up_total 1"), response.body());
            assertTrue(response.body().contains("jvm_heap_used_bytes "), response.body());
            assertTrue(response.body().contains("jvm_gc_collections_total{gc="), response.body());
        }
    }
}
