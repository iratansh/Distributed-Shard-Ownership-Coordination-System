package dsoc.chaos.workload;

import com.google.protobuf.ByteString;
import dsoc.chaos.history.History;
import dsoc.chaos.history.Op;
import dsoc.client.CompareAndSetResult;
import dsoc.client.DsocClient;
import dsoc.client.DsocException;
import dsoc.client.Versioned;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Concurrent clients issuing reads, writes and compare-and-sets on a few registers through the
 * client API (ROADMAP M6), recording every operation in a {@link History}.
 *
 * <p>Every write writes a distinct value (client number and sequence number), as the checker
 * requires. Compare-and-sets expect the last revision this client saw for the key, so some succeed
 * and some fail. Reads are linearizable.
 *
 * <p>Each client has its own {@link DsocClient} and so its own session: commands it retries (after
 * timeouts, lost connections, leader changes) carry the same sequence number, and the cluster
 * applies each at most once. If it applied one twice, the checker would see one value at two
 * revisions. An operation that fails with {@link DsocException#mayHaveBeenApplied()} is recorded
 * with an unknown outcome; one that definitely was not applied is left out.
 */
public final class RegisterWorkload {

    private final int clients;
    private final List<String> keys;
    private final Supplier<DsocClient> clientFactory;
    private final History history = new History();
    private final AtomicBoolean stop = new AtomicBoolean();
    private final List<Thread> threads = new ArrayList<>();
    private final List<DsocClient> opened = new ArrayList<>();

    public RegisterWorkload(int clients, int keys, Supplier<DsocClient> clientFactory) {
        this.clients = clients;
        this.keys = new ArrayList<>();
        for (int k = 0; k < keys; k++) {
            this.keys.add("r" + k);
        }
        this.clientFactory = clientFactory;
    }

    public History history() {
        return history;
    }

    public List<String> keys() {
        return List.copyOf(keys);
    }

    /** Starts the client threads. */
    public void start(long seed) {
        final SplittableRandom seeds = new SplittableRandom(seed);
        for (int c = 0; c < clients; c++) {
            final Worker worker = new Worker(c, newClient(), seeds.split());
            threads.add(Thread.ofPlatform().name("workload-" + c).start(worker::run));
        }
    }

    /** Stops issuing operations, waits for operations in flight, and closes the clients. */
    public void stop() throws InterruptedException {
        stop.set(true);
        for (final Thread thread : threads) {
            thread.join();
        }
        synchronized (opened) {
            opened.forEach(DsocClient::close);
        }
    }

    /**
     * Reads every key once with a fresh client, recording the reads; run after faults are healed
     * so that late effects of unknown operations are observed.
     */
    public void finalReads() {
        try (DsocClient client = newClient()) {
            final Worker worker = new Worker(clients, client, new SplittableRandom(0));
            for (final String key : keys) {
                worker.read(key);
            }
        }
    }

    private DsocClient newClient() {
        final DsocClient client = clientFactory.get();
        synchronized (opened) {
            opened.add(client);
        }
        return client;
    }

    private final class Worker {
        private final int process;
        private final DsocClient client;
        private final SplittableRandom random;
        private final Map<String, Long> lastRevision = new HashMap<>();
        private int sequence;

        Worker(int process, DsocClient client, SplittableRandom random) {
            this.process = process;
            this.client = client;
            this.random = random;
        }

        void run() {
            while (!stop.get()) {
                final String key = keys.get(random.nextInt(keys.size()));
                final int dice = random.nextInt(10);
                if (dice < 4) {
                    read(key);
                } else if (dice < 7) {
                    write(key);
                } else {
                    compareAndSet(key);
                }
            }
        }

        void read(String key) {
            final History.Pending op = history.invoke(process, Op.Kind.READ, key, null, 0);
            try {
                final Versioned value = client.read(key);
                op.read(value.found() ? value.valueUtf8() : null, value.revision());
                lastRevision.put(key, value.revision());
            } catch (DsocException | RuntimeException e) {
                op.unknown();
            }
        }

        void write(String key) {
            final String value = "p" + process + "-" + ++sequence;
            final History.Pending op = history.invoke(process, Op.Kind.WRITE, key, value, 0);
            try {
                final long revision = client.write(key, value);
                op.ok(revision);
                lastRevision.put(key, revision);
            } catch (DsocException e) {
                failed(op, e);
            } catch (RuntimeException e) {
                op.unknown();
            }
        }

        void compareAndSet(String key) {
            final String value = "p" + process + "-" + ++sequence;
            final long expected = lastRevision.getOrDefault(key, 0L);
            final History.Pending op = history.invoke(process, Op.Kind.CAS, key, value, expected);
            try {
                final CompareAndSetResult result = client.compareAndSet(key, expected, ByteString.copyFromUtf8(value));
                if (result.succeeded()) {
                    op.ok(result.revision());
                } else {
                    op.failed(result.revision());
                }
                lastRevision.put(key, result.revision());
            } catch (DsocException e) {
                failed(op, e);
            } catch (RuntimeException e) {
                op.unknown();
            }
        }

        private void failed(History.Pending op, DsocException e) {
            if (e.mayHaveBeenApplied()) {
                op.unknown();
            } else {
                op.discard();
            }
        }
    }
}
