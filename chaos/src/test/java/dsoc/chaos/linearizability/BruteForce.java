package dsoc.chaos.linearizability;

import dsoc.chaos.history.Op;
import dsoc.chaos.history.Op.Kind;
import dsoc.chaos.history.Op.Outcome;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;

/**
 * An independent, exhaustive linearizability check for small single-key histories without unknown
 * outcomes: tries every order consistent with real time against a plain (value, revision)
 * register.
 */
final class BruteForce {

    private static final List<Kind> KINDS = List.of(Kind.READ, Kind.WRITE, Kind.CAS);

    private BruteForce() {}

    static List<Op> randomHistory(SplittableRandom random) {
        final int n = 1 + random.nextInt(6);
        final List<Long> freeRevisions = new ArrayList<>(List.of(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L));
        final List<String> values = new ArrayList<>();
        final List<Long> revisions = new ArrayList<>();
        revisions.add(0L);
        final List<Op> ops = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            final long invoke = random.nextInt(20);
            final long complete = invoke + random.nextInt(10);
            final Kind kind = KINDS.get(random.nextInt(KINDS.size()));
            switch (kind) {
                case WRITE -> {
                    final long revision = freeRevisions.remove(random.nextInt(freeRevisions.size()));
                    values.add("w" + i);
                    revisions.add(revision);
                    ops.add(new Op(i, i, kind, "k", "w" + i, 0, Outcome.OK, revision, invoke, complete));
                }
                case CAS -> {
                    final long expected = revisions.get(random.nextInt(revisions.size()));
                    values.add("w" + i);
                    if (random.nextBoolean()) {
                        final long revision = freeRevisions.remove(random.nextInt(freeRevisions.size()));
                        revisions.add(revision);
                        ops.add(new Op(i, i, kind, "k", "w" + i, expected, Outcome.OK, revision, invoke, complete));
                    } else {
                        final long current = revisions.get(random.nextInt(revisions.size()));
                        ops.add(new Op(i, i, kind, "k", "w" + i, expected, Outcome.FAIL, current, invoke, complete));
                    }
                }
                case READ -> ops.add(null); // Filled in below, once all writes are known.
            }
        }
        for (int i = 0; i < n; i++) {
            if (ops.get(i) != null) {
                continue;
            }
            final long invoke = random.nextInt(20);
            final long complete = invoke + random.nextInt(10);
            final int pick = random.nextInt(values.size() + 1);
            if (pick == values.size()) {
                ops.set(i, new Op(i, i, Kind.READ, "k", null, 0, Outcome.OK, 0, invoke, complete));
                continue;
            }
            final String value = values.get(pick);
            final Op writer = ops.stream().filter(o -> o != null && value.equals(o.value())).findFirst().orElseThrow();
            final long revision = random.nextInt(5) == 0 || writer.outcome() != Outcome.OK
                    ? revisions.get(random.nextInt(revisions.size()))
                    : writer.revision();
            ops.set(i, new Op(i, i, Kind.READ, "k", value, 0, Outcome.OK, revision, invoke, complete));
        }
        return ops;
    }

    static boolean isLinearizable(List<Op> ops) {
        return search(ops, new boolean[ops.size()], 0, null, 0);
    }

    private static boolean search(List<Op> ops, boolean[] done, int count, String value, long revision) {
        if (count == ops.size()) {
            return true;
        }
        for (int i = 0; i < ops.size(); i++) {
            if (done[i] || !minimal(ops, done, i)) {
                continue;
            }
            final Op op = ops.get(i);
            String nextValue = value;
            long nextRevision = revision;
            final boolean ok;
            switch (op.kind()) {
                case READ -> ok = java.util.Objects.equals(op.value(), value) && op.revision() == revision;
                case WRITE -> {
                    ok = op.revision() > revision;
                    nextValue = op.value();
                    nextRevision = op.revision();
                }
                case CAS -> {
                    if (op.outcome() == Outcome.OK) {
                        ok = revision == op.expectedRevision() && op.revision() > revision;
                        nextValue = op.value();
                        nextRevision = op.revision();
                    } else {
                        ok = revision != op.expectedRevision() && revision == op.revision();
                    }
                }
                default -> throw new AssertionError();
            }
            if (ok) {
                done[i] = true;
                if (search(ops, done, count + 1, nextValue, nextRevision)) {
                    return true;
                }
                done[i] = false;
            }
        }
        return false;
    }

    /** No unplaced operation completed strictly before {@code i} was invoked. */
    private static boolean minimal(List<Op> ops, boolean[] done, int i) {
        for (int j = 0; j < ops.size(); j++) {
            if (!done[j] && j != i && ops.get(j).completeNanos() < ops.get(i).invokeNanos()) {
                return false;
            }
        }
        return true;
    }
}
