package dsoc.observability;

import java.io.IOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryUsage;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.OptionalLong;

/**
 * JVM metrics computed at scrape time: heap, garbage collection, threads, CPU, allocation, and
 * resident memory where the OS reports it (Linux {@code /proc}). ROADMAP M10; AGENTS.md §6.3.
 */
public final class JvmMetrics implements Metrics.Collector {

    private static final Path PROC_STATUS = Path.of("/proc/self/status");

    @Override
    public void collect(Metrics.Sink sink) {
        final MemoryUsage heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
        sink.gauge("jvm_heap_used_bytes", "Heap in use", Map.of(), (double) heap.getUsed());
        sink.gauge("jvm_heap_committed_bytes", "Heap committed", Map.of(), (double) heap.getCommitted());
        sink.gauge("jvm_heap_max_bytes", "Maximum heap", Map.of(), (double) heap.getMax());
        for (final GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
            final Map<String, String> labels = Map.of("gc", gc.getName());
            sink.counter("jvm_gc_collections_total", "Garbage collections", labels, (double) gc.getCollectionCount());
            sink.counter("jvm_gc_collection_seconds_total", "Time in garbage collection", labels,
                    gc.getCollectionTime() / 1000.0);
        }
        sink.gauge("jvm_threads", "Live threads", Map.of(), ManagementFactory.getThreadMXBean().getThreadCount());
        if (ManagementFactory.getThreadMXBean() instanceof com.sun.management.ThreadMXBean threads
                && threads.isThreadAllocatedMemoryEnabled()) {
            sink.counter("jvm_allocated_bytes_total", "Bytes allocated by all threads", Map.of(),
                    (double) threads.getTotalThreadAllocatedBytes());
        }
        if (ManagementFactory.getOperatingSystemMXBean() instanceof com.sun.management.OperatingSystemMXBean os) {
            sink.counter("process_cpu_seconds_total", "CPU time used by the process", Map.of(), os.getProcessCpuTime() / 1e9);
        }
        sink.gauge("process_uptime_seconds", "Time since the JVM started", Map.of(),
                ManagementFactory.getRuntimeMXBean().getUptime() / 1000.0);
        residentBytes().ifPresent(rss -> sink.gauge("process_resident_memory_bytes", "Resident memory (Linux)", Map.of(), (double) rss));
    }

    private static OptionalLong residentBytes() {
        if (!Files.isReadable(PROC_STATUS)) {
            return OptionalLong.empty();
        }
        try {
            for (final String line : Files.readAllLines(PROC_STATUS)) {
                if (line.startsWith("VmRSS:")) {
                    // "VmRSS:     123456 kB"
                    final String value = line.substring("VmRSS:".length()).trim();
                    final int space = value.indexOf(' ');
                    return OptionalLong.of(Long.parseLong(space < 0 ? value : value.substring(0, space)) * 1024);
                }
            }
        } catch (IOException | RuntimeException e) {
            // Not available.
        }
        return OptionalLong.empty();
    }
}
