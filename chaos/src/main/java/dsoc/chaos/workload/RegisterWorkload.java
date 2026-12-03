package dsoc.chaos.workload;

import com.google.protobuf.ByteString;
import dsoc.chaos.history.History;
import dsoc.chaos.history.Op;
import dsoc.consensus.CoordinationMessages;
import dsoc.protocol.statemachine.v1.CommandResult;
import dsoc.protocol.statemachine.v1.QueryResult;
import dsoc.protocol.statemachine.v1.RegisterValue;
import dsoc.protocol.statemachine.v1.Rejection;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.RaftClientReply;

/**
 * Concurrent clients issuing reads, writes and compare-and-sets on a few registers, recording every
 * operation in a {@link History}.
 *
 * <p>Every write writes a distinct value (client number and sequence number), as the checker
 * requires. Compare-and-sets expect the last revision this client saw for the key, so some succeed
 * and some fail. Reads use Ratis's linearizable read path. Any exception, or a reply that is not a
 * definite result, is recorded as an unknown outcome: the operation may still take effect.
 *
 * <p>Each client runs on its own thread with its own {@link RaftClient}, so Ratis's retry cache
 * deduplicates its retries.
 */
public final class RegisterWorkload {

    private final int clients;
    private final List<String> keys;
    private final Supplier<RaftClient> clientFactory;
    private final History history = new History();
    private final AtomicBoolean stop = new AtomicBoolean();
    private final List<Thread> threads = new ArrayList<>();

    public RegisterWorkload(int clients, int keys, Supplier<RaftClient> clientFactory) {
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
            final Worker worker = new Worker(c, clientFactory.get(), seeds.split());
            threads.add(Thread.ofPlatform().name("workload-" + c).start(worker::run));
        }
    }

    /** Stops issuing operations and waits for operations in flight to finish. */
    public void stop() throws InterruptedException {
        stop.set(true);
        for (final Thread thread : threads) {
            thread.join();
        }
    }

    /**
     * Reads every key once with a fresh client, recording the reads; run after faults are healed
     * so that late effects of unknown operations are observed.
     */
    public void finalReads(RaftClient client) {
        final Worker worker = new Worker(clients, client, new SplittableRandom(0));
        for (final String key : keys) {
            worker.read(key);
        }
    }

    /** Successful operations (reads, writes, compare-and-sets, failed compare-and-sets) so far. */
    public long completed() {
        return history.ops().stream().filter(op -> op.outcome() != Op.Outcome.UNKNOWN).count();
    }

    private final class Worker {
        private final int process;
        private final RaftClient client;
        private final SplittableRandom random;
        private final Map<String, Long> lastRevision = new HashMap<>();
        private int sequence;

        Worker(int process, RaftClient client, SplittableRandom random) {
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
                final RaftClientReply reply = client.io().sendReadOnly(CoordinationMessages.read(key));
                if (reply.isSuccess()) {
                    final QueryResult result = CoordinationMessages.queryResult(reply.getMessage());
                    if (result.hasRegisterValue()) {
                        final RegisterValue value = result.getRegisterValue();
                        op.read(value.getFound() ? value.getValue().toStringUtf8() : null, value.getRevision());
                        lastRevision.put(key, value.getRevision());
                        return;
                    }
                }
                op.unknown();
            } catch (IOException | RuntimeException e) {
                op.unknown();
            }
        }

        void write(String key) {
            final String value = "p" + process + "-" + ++sequence;
            final History.Pending op = history.invoke(process, Op.Kind.WRITE, key, value, 0);
            try {
                final RaftClientReply reply = client.io().send(CoordinationMessages.write(key, value));
                final CommandResult result = reply.isSuccess() ? CoordinationMessages.commandResult(reply.getMessage()) : null;
                if (result != null && result.hasRegisterWritten()) {
                    op.ok(result.getRegisterWritten().getRevision());
                    lastRevision.put(key, result.getRegisterWritten().getRevision());
                } else {
                    op.unknown();
                }
            } catch (IOException | RuntimeException e) {
                op.unknown();
            }
        }

        void compareAndSet(String key) {
            final String value = "p" + process + "-" + ++sequence;
            final long expected = lastRevision.getOrDefault(key, 0L);
            final History.Pending op = history.invoke(process, Op.Kind.CAS, key, value, expected);
            try {
                final RaftClientReply reply = client.io().send(
                        CoordinationMessages.compareAndSet(key, expected, ByteString.copyFromUtf8(value)));
                final CommandResult result = reply.isSuccess() ? CoordinationMessages.commandResult(reply.getMessage()) : null;
                if (result != null && result.hasRegisterWritten()) {
                    op.ok(result.getRegisterWritten().getRevision());
                    lastRevision.put(key, result.getRegisterWritten().getRevision());
                } else if (result != null && result.hasRejection()
                        && result.getRejection().getCode() == Rejection.Code.REVISION_MISMATCH) {
                    op.failed(result.getRejection().getCurrentRevision());
                    lastRevision.put(key, result.getRejection().getCurrentRevision());
                } else {
                    op.unknown();
                }
            } catch (IOException | RuntimeException e) {
                op.unknown();
            }
        }
    }
}
