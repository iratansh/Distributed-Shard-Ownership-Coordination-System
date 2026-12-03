package dsoc.chaos.history;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Records operations from concurrent clients. Times come from {@link System#nanoTime()} in this
 * JVM, so they are comparable across client threads.
 *
 * <p>Thread-safe.
 */
public final class History {

    private final List<Op> ops = new ArrayList<>();
    private int nextId;

    /** Starts an operation. Call exactly one completion method on the result. */
    public Pending invoke(int process, Op.Kind kind, String key, String value, long expectedRevision) {
        final int id;
        synchronized (this) {
            id = nextId++;
        }
        return new Pending(id, process, kind, key, value, expectedRevision, System.nanoTime());
    }

    public synchronized List<Op> ops() {
        return List.copyOf(ops);
    }

    /** Writes every operation, one per line, in invocation order (for failure analysis). */
    public void writeTo(Path file) throws IOException {
        final List<String> lines = ops().stream()
                .sorted(Comparator.comparingLong(Op::invokeNanos))
                .map(Op::toString)
                .toList();
        Files.write(file, lines, StandardCharsets.UTF_8);
    }

    private synchronized void add(Op op) {
        ops.add(op);
    }

    /** An operation that has been sent and not yet completed. */
    public final class Pending {
        private final int id;
        private final int process;
        private final Op.Kind kind;
        private final String key;
        private final String value;
        private final long expectedRevision;
        private final long invokeNanos;
        private boolean completed;

        private Pending(int id, int process, Op.Kind kind, String key, String value, long expectedRevision, long invokeNanos) {
            this.id = id;
            this.process = process;
            this.kind = kind;
            this.key = key;
            this.value = value;
            this.expectedRevision = expectedRevision;
            this.invokeNanos = invokeNanos;
        }

        /** A write or compare-and-set took effect, giving the register {@code revision}. */
        public Op ok(long revision) {
            if (kind == Op.Kind.READ) {
                throw new IllegalStateException("use read() for reads");
            }
            return complete(value, Op.Outcome.OK, revision, System.nanoTime());
        }

        /** A read returned {@code readValue} ({@code null} if absent) at {@code revision}. */
        public Op read(String readValue, long revision) {
            if (kind != Op.Kind.READ) {
                throw new IllegalStateException("not a read");
            }
            return complete(readValue, Op.Outcome.OK, revision, System.nanoTime());
        }

        /** A compare-and-set did not match; the register's revision was {@code currentRevision}. */
        public Op failed(long currentRevision) {
            return complete(value, Op.Outcome.FAIL, currentRevision, System.nanoTime());
        }

        /** The operation definitely did not take effect (for example, it was rejected): leave it out. */
        public void discard() {
            if (completed) {
                throw new IllegalStateException("operation " + id + " already completed");
            }
            completed = true;
        }

        /** The outcome is unknown: the operation may or may not take effect. */
        public Op unknown() {
            return complete(kind == Op.Kind.READ ? null : value, Op.Outcome.UNKNOWN, 0, Long.MAX_VALUE);
        }

        private Op complete(String opValue, Op.Outcome outcome, long revision, long completeNanos) {
            if (completed) {
                throw new IllegalStateException("operation " + id + " already completed");
            }
            completed = true;
            final Op op = new Op(id, process, kind, key, opValue, expectedRevision, outcome, revision, invokeNanos, completeNanos);
            add(op);
            return op;
        }
    }
}
