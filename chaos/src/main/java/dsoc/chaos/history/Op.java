package dsoc.chaos.history;

import java.util.Objects;

/**
 * One client operation on a register, as the client observed it: when it was invoked, when (and
 * whether) it completed, and what it returned.
 *
 * @param id unique within a history
 * @param process the client that issued it; a client's operations never overlap
 * @param kind read, write or compare-and-set
 * @param key the register
 * @param value for writes and compare-and-sets, the value written. For reads, the value read
 *     ({@code null} if the register was absent or the outcome is unknown)
 * @param expectedRevision for compare-and-set, the expected revision; otherwise 0
 * @param outcome whether it took effect
 * @param revision for successful writes and compare-and-sets, the register's new revision; for
 *     successful reads, the revision read (0 if absent); for failed compare-and-sets, the
 *     register's revision at the time. 0 for unknown outcomes.
 * @param invokeNanos {@link System#nanoTime()} just before the request was sent
 * @param completeNanos {@link System#nanoTime()} just after the reply arrived, or {@link
 *     Long#MAX_VALUE} if the outcome is unknown: the operation may take effect at any later time,
 *     or never
 */
public record Op(
        int id,
        int process,
        Kind kind,
        String key,
        String value,
        long expectedRevision,
        Outcome outcome,
        long revision,
        long invokeNanos,
        long completeNanos) {

    public enum Kind {
        READ,
        WRITE,
        CAS
    }

    public enum Outcome {
        /** Took effect; the result is known. */
        OK,
        /** Definitely did not change the register: a compare-and-set whose revision did not match. */
        FAIL,
        /** Timed out or failed in a way that leaves open whether it took effect. */
        UNKNOWN
    }

    public Op {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(outcome, "outcome");
        if (kind != Kind.READ) {
            Objects.requireNonNull(value, "value");
        }
        if (outcome == Outcome.FAIL && kind != Kind.CAS) {
            throw new IllegalArgumentException("only compare-and-set can fail definitely: " + kind);
        }
        if ((outcome == Outcome.UNKNOWN) != (completeNanos == Long.MAX_VALUE)) {
            throw new IllegalArgumentException("unknown outcomes, and only they, never complete");
        }
        if (completeNanos < invokeNanos) {
            throw new IllegalArgumentException("completes before it was invoked");
        }
    }

    @Override
    public String toString() {
        final String args = switch (kind) {
            case READ -> "";
            case WRITE -> value;
            case CAS -> expectedRevision + " -> " + value;
        };
        final String result = switch (outcome) {
            case UNKNOWN -> "?";
            case FAIL -> "fail (revision " + revision + ")";
            case OK -> kind == Kind.READ
                    ? (value == null ? "absent" : value + "@" + revision)
                    : "ok @" + revision;
        };
        final String end = completeNanos == Long.MAX_VALUE ? "inf" : Long.toString(completeNanos);
        return String.format("#%d p%d %s %s(%s) = %s  [%d, %s]", id, process, key, kind, args, result, invokeNanos, end);
    }
}
