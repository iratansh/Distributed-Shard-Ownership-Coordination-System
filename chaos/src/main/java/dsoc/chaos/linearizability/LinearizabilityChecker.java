package dsoc.chaos.linearizability;

import dsoc.chaos.history.Op;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Checks that a history of register operations is linearizable: that there is a single order of
 * the operations, consistent with their real-time order, in which every result matches a
 * sequential register.
 *
 * <h2>Model</h2>
 *
 * Each key is an independent register with a value and a revision. Linearizability is a local
 * property (Herlihy and Wing, 1990), so each key's operations are checked separately. The register
 * semantics match {@code CoordinationState}:
 *
 * <ul>
 *   <li>A write sets the value. Its revision is the log index of the write, so revisions strictly
 *       increase in the order writes take effect.
 *   <li>A compare-and-set writes only if the register's revision equals the expected one (0 =
 *       absent). Otherwise it fails and reports the current revision.
 *   <li>A read returns the value and revision, or absent.
 * </ul>
 *
 * <p>Every write in a history must write a distinct value, so that a value identifies the write
 * that produced it. Revisions come from the system, so before searching the checker learns each
 * value's revision from the operations that observed it, and rejects contradictions outright: one
 * value at two revisions (a write applied twice), or two values at one revision.
 *
 * <p>An operation with an unknown outcome may take effect at any time after its invocation, or
 * never. Unknown reads constrain nothing and are ignored.
 *
 * <h2>Search</h2>
 *
 * The Wing and Gong search with Lowe's memoization of (linearized set, model state), as in
 * Porcupine and Knossos. The model state is the set of values the register could hold, which
 * handles operations that may or may not have taken effect. The search is exponential in the worst
 * case, so it stops after a time budget and reports {@link Verdict#UNKNOWN}.
 */
public final class LinearizabilityChecker {

    /** Revision placeholder for a value no completed operation observed. */
    private static final long UNKNOWN_REVISION = -1;

    public enum Verdict {
        LINEARIZABLE,
        NOT_LINEARIZABLE,
        /** The search ran out of time. */
        UNKNOWN
    }

    /**
     * The outcome of a check.
     *
     * @param verdict whether a linearization was found
     * @param key the key that is not linearizable (or ran out of time), or {@code null}
     * @param explanation human-readable detail for failures
     */
    public record Result(Verdict verdict, String key, String explanation) {
        public boolean isLinearizable() {
            return verdict == Verdict.LINEARIZABLE;
        }
    }

    private LinearizabilityChecker() {}

    /** Checks every key of {@code ops} within {@code budgetMillis} of computation in total. */
    public static Result check(List<Op> ops, long budgetMillis) {
        final long deadline = System.nanoTime() + budgetMillis * 1_000_000L;
        final Map<String, List<Op>> byKey = ops.stream()
                .collect(Collectors.groupingBy(Op::key, TreeMap::new, Collectors.toList()));
        for (final Map.Entry<String, List<Op>> entry : byKey.entrySet()) {
            final Result result = new KeyCheck(entry.getKey(), entry.getValue()).run(deadline);
            if (!result.isLinearizable()) {
                return result;
            }
        }
        return new Result(Verdict.LINEARIZABLE, null, "");
    }

    /**
     * The register's value ({@code null} = absent) and revision. The revision of a value that no
     * completed operation observed is {@link #UNKNOWN_REVISION} until a failed compare-and-set
     * reveals it.
     */
    private record State(String value, long revision) {
        static final State ABSENT = new State(null, 0);

        @Override
        public String toString() {
            return value == null ? "absent" : value + "@" + (revision == UNKNOWN_REVISION ? "?" : revision);
        }
    }

    private record CacheKey(BitSet linearized, Set<State> states) {}

    /** An invocation or completion of an operation, in a doubly linked list ordered by time. */
    private static final class Entry {
        final Op op;
        final int index;
        final boolean isCall;
        Entry match;
        Entry prev;
        Entry next;

        Entry(Op op, int index, boolean isCall) {
            this.op = op;
            this.index = index;
            this.isCall = isCall;
        }

        long time() {
            return isCall ? op.invokeNanos() : op.completeNanos();
        }
    }

    private record Frame(Entry call, Set<State> states) {}

    private static final class KeyCheck {
        private final String key;
        private final List<Op> ops;
        private final Map<String, Long> revisionOf = new HashMap<>();
        private final Map<Long, String> valueAt = new HashMap<>();

        KeyCheck(String key, List<Op> ops) {
            this.key = key;
            // Unknown reads constrain nothing.
            this.ops = ops.stream()
                    .filter(op -> !(op.kind() == Op.Kind.READ && op.outcome() == Op.Outcome.UNKNOWN))
                    .toList();
        }

        Result run(long deadline) {
            final String contradiction = learnRevisions();
            if (contradiction != null) {
                return new Result(Verdict.NOT_LINEARIZABLE, key, contradiction);
            }
            return search(deadline);
        }

        /** Builds the value/revision maps; returns a description of any contradiction. */
        private String learnRevisions() {
            final Set<String> written = new HashSet<>();
            for (final Op op : ops) {
                if (op.kind() != Op.Kind.READ && !written.add(op.value())) {
                    throw new IllegalArgumentException("value written twice on key " + key + ": " + op.value());
                }
            }
            for (final Op op : ops) {
                if (op.outcome() != Op.Outcome.OK) {
                    continue;
                }
                if (op.kind() == Op.Kind.READ && op.value() == null) {
                    if (op.revision() != 0) {
                        return "read absent at revision " + op.revision() + ": " + op;
                    }
                    continue;
                }
                if (op.kind() == Op.Kind.READ && !written.contains(op.value())) {
                    return "read a value that was never written: " + op;
                }
                if (op.revision() <= 0) {
                    return "non-positive revision for a value: " + op;
                }
                final Long previous = revisionOf.putIfAbsent(op.value(), op.revision());
                if (previous != null && previous != op.revision()) {
                    return "value " + op.value() + " observed at revisions " + previous + " and " + op.revision()
                            + " (applied twice?): " + op;
                }
                final String other = valueAt.putIfAbsent(op.revision(), op.value());
                if (other != null && !other.equals(op.value())) {
                    return "revision " + op.revision() + " holds both " + other + " and " + op.value() + ": " + op;
                }
            }
            return null;
        }

        private State written(String value) {
            return new State(value, revisionOf.getOrDefault(value, UNKNOWN_REVISION));
        }

        /** Whether writing {@code value} on top of {@code state} keeps revisions increasing. */
        private boolean revisionIncreases(State state, String value) {
            final long after = revisionOf.getOrDefault(value, UNKNOWN_REVISION);
            return state.revision() == UNKNOWN_REVISION || after == UNKNOWN_REVISION || after > state.revision();
        }

        /**
         * Whether {@code state}'s revision can be {@code revision}. An unobserved value's revision
         * can be any revision that no observed value holds.
         */
        private boolean couldHaveRevision(State state, long revision) {
            if (state.revision() != UNKNOWN_REVISION) {
                return state.revision() == revision;
            }
            return revision > 0 && !valueAt.containsKey(revision);
        }

        /** Adds the possible states after {@code op} from {@code state}; none if it cannot happen. */
        private void step(State state, Op op, Set<State> out) {
            switch (op.kind()) {
                case READ -> {
                    if (Objects.equals(state.value(), op.value())) {
                        out.add(state);
                    }
                }
                case WRITE -> {
                    if (op.outcome() == Op.Outcome.UNKNOWN) {
                        out.add(state); // Never took effect.
                    }
                    if (revisionIncreases(state, op.value())) {
                        out.add(written(op.value()));
                    }
                }
                case CAS -> {
                    final boolean couldMatch = couldHaveRevision(state, op.expectedRevision());
                    switch (op.outcome()) {
                        case OK -> {
                            if (couldMatch && revisionIncreases(state, op.value())) {
                                out.add(written(op.value()));
                            }
                        }
                        case FAIL -> {
                            // The reported revision is the current one, and differs from the expected one.
                            if (op.revision() != op.expectedRevision() && couldHaveRevision(state, op.revision())) {
                                out.add(new State(state.value(), op.revision()));
                            }
                        }
                        case UNKNOWN -> {
                            out.add(state); // Did not match, or never took effect.
                            if (couldMatch && revisionIncreases(state, op.value())) {
                                out.add(written(op.value()));
                            }
                        }
                    }
                }
            }
        }

        private Set<State> step(Set<State> states, Op op) {
            final Set<State> next = new HashSet<>();
            for (final State state : states) {
                step(state, op, next);
            }
            return next;
        }

        private Result search(long deadline) {
            final Entry head = buildEntries();
            Set<State> states = Set.of(State.ABSENT);
            final BitSet linearized = new BitSet(ops.size());
            final Set<CacheKey> cache = new HashSet<>();
            final Deque<Frame> calls = new ArrayDeque<>();
            int deepest = -1;
            Entry stuckAt = null;
            Set<State> stuckStates = states;
            long steps = 0;

            Entry entry = head.next;
            while (head.next != null) {
                if ((++steps & 0xFFF) == 0 && System.nanoTime() > deadline) {
                    return new Result(Verdict.UNKNOWN, key, "time budget exhausted after " + steps + " steps");
                }
                if (entry.isCall) {
                    final Set<State> next = step(states, entry.op);
                    if (!next.isEmpty()) {
                        final BitSet candidate = (BitSet) linearized.clone();
                        candidate.set(entry.index);
                        if (cache.add(new CacheKey(candidate, next))) {
                            calls.push(new Frame(entry, states));
                            states = next;
                            linearized.set(entry.index);
                            lift(entry);
                            entry = head.next;
                            continue;
                        }
                    }
                    entry = entry.next;
                } else {
                    // A completed operation that cannot be linearized yet: backtrack.
                    if (calls.size() > deepest) {
                        deepest = calls.size();
                        stuckAt = entry;
                        stuckStates = states;
                    }
                    if (calls.isEmpty()) {
                        return new Result(Verdict.NOT_LINEARIZABLE, key, explain(stuckAt, stuckStates, deepest));
                    }
                    final Frame frame = calls.pop();
                    states = frame.states();
                    linearized.clear(frame.call().index);
                    unlift(frame.call());
                    entry = frame.call().next;
                }
            }
            return new Result(Verdict.LINEARIZABLE, key, "");
        }

        private String explain(Entry stuckAt, Set<State> states, int deepest) {
            final Op op = stuckAt.op;
            final List<String> concurrent = ops.stream()
                    .filter(o -> o.invokeNanos() <= op.completeNanos() && o.completeNanos() >= op.invokeNanos())
                    .sorted(Comparator.comparingLong(Op::invokeNanos))
                    .map(o -> "  " + o)
                    .toList();
            return "key " + key + ": no linearization of " + ops.size() + " operations; the longest prefix ("
                    + deepest + " operations) cannot be extended past\n  " + op
                    + "\nwhen the register could be " + states
                    + "\nconcurrent operations:\n" + String.join("\n", concurrent);
        }

        /** Calls and completions in time order; a call sorts before a completion at the same time. */
        private Entry buildEntries() {
            final List<Entry> entries = new ArrayList<>(2 * ops.size());
            for (int i = 0; i < ops.size(); i++) {
                final Op op = ops.get(i);
                final Entry call = new Entry(op, i, true);
                final Entry completion = new Entry(op, i, false);
                call.match = completion;
                entries.add(call);
                entries.add(completion);
            }
            entries.sort(Comparator.comparingLong(Entry::time).thenComparing(e -> !e.isCall));
            final Entry head = new Entry(null, -1, false);
            Entry previous = head;
            for (final Entry e : entries) {
                previous.next = e;
                e.prev = previous;
                previous = e;
            }
            return head;
        }

        /** Removes a call and its completion from the list. */
        private static void lift(Entry call) {
            call.prev.next = call.next;
            if (call.next != null) {
                call.next.prev = call.prev;
            }
            final Entry completion = call.match;
            completion.prev.next = completion.next;
            if (completion.next != null) {
                completion.next.prev = completion.prev;
            }
        }

        /** Undoes {@link #lift}, in reverse order. */
        private static void unlift(Entry call) {
            final Entry completion = call.match;
            completion.prev.next = completion;
            if (completion.next != null) {
                completion.next.prev = completion;
            }
            call.prev.next = call;
            if (call.next != null) {
                call.next.prev = call;
            }
        }
    }
}
