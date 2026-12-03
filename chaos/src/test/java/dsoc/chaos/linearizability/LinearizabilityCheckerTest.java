package dsoc.chaos.linearizability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.chaos.history.Op;
import dsoc.chaos.history.Op.Kind;
import dsoc.chaos.history.Op.Outcome;
import dsoc.chaos.linearizability.LinearizabilityChecker.Result;
import dsoc.chaos.linearizability.LinearizabilityChecker.Verdict;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

class LinearizabilityCheckerTest {

    private static final long INF = Long.MAX_VALUE;
    private static final long BUDGET_MS = 10_000;

    private final List<Op> ops = new ArrayList<>();

    private void write(String value, long revision, long invoke, long complete) {
        add(Kind.WRITE, "k", value, 0, Outcome.OK, revision, invoke, complete);
    }

    private void unknownWrite(String value, long invoke) {
        add(Kind.WRITE, "k", value, 0, Outcome.UNKNOWN, 0, invoke, INF);
    }

    private void read(String value, long revision, long invoke, long complete) {
        add(Kind.READ, "k", value, 0, Outcome.OK, revision, invoke, complete);
    }

    private void cas(long expected, String value, Outcome outcome, long revision, long invoke, long complete) {
        add(Kind.CAS, "k", value, expected, outcome, revision, invoke, complete);
    }

    private void add(Kind kind, String key, String value, long expected, Outcome outcome, long revision, long invoke, long complete) {
        ops.add(new Op(ops.size(), ops.size(), kind, key, value, expected, outcome, revision, invoke, complete));
    }

    private Verdict verdict() {
        return LinearizabilityChecker.check(ops, BUDGET_MS).verdict();
    }

    @Test
    void sequentialHistoryIsLinearizable() {
        read(null, 0, 0, 1);
        write("a", 5, 2, 3);
        read("a", 5, 4, 5);
        cas(5, "b", Outcome.OK, 9, 6, 7);
        cas(5, "c", Outcome.FAIL, 9, 8, 9);
        read("b", 9, 10, 11);
        assertEquals(Verdict.LINEARIZABLE, verdict());
    }

    @Test
    void staleReadAfterACompletedWriteIsNotLinearizable() {
        write("a", 5, 0, 1);
        write("b", 7, 2, 3);
        read("a", 5, 4, 5);
        final Result result = LinearizabilityChecker.check(ops, BUDGET_MS);
        assertEquals(Verdict.NOT_LINEARIZABLE, result.verdict());
        assertEquals("k", result.key());
        assertTrue(result.explanation().contains("READ"), result.explanation());
    }

    @Test
    void aReadConcurrentWithAWriteMaySeeEitherValue() {
        write("a", 5, 0, 1);
        write("b", 7, 2, 10);
        read("a", 5, 3, 4);
        read("b", 7, 5, 6);
        assertEquals(Verdict.LINEARIZABLE, verdict());
    }

    @Test
    void readsMustNotGoBackInTime() {
        write("a", 5, 0, 1);
        write("b", 7, 2, 10);
        read("b", 7, 3, 4);
        read("a", 5, 5, 6); // b already observed, and b's write cannot be undone.
        assertEquals(Verdict.NOT_LINEARIZABLE, verdict());
    }

    @Test
    void anUnknownWriteMayTakeEffectLater() {
        write("a", 5, 0, 1);
        unknownWrite("b", 2);
        read("a", 5, 3, 4);
        read("b", 8, 50, 51);
        read("b", 8, 60, 61);
        assertEquals(Verdict.LINEARIZABLE, verdict());
    }

    @Test
    void anUnknownWriteMayNeverTakeEffect() {
        write("a", 5, 0, 1);
        unknownWrite("b", 2);
        read("a", 5, 30, 31);
        assertEquals(Verdict.LINEARIZABLE, verdict());
    }

    @Test
    void anUnknownWriteTakesEffectAtMostOnce() {
        write("a", 5, 0, 1);
        unknownWrite("b", 2);
        read("b", 8, 3, 4);
        read("a", 5, 5, 6);
        assertEquals(Verdict.NOT_LINEARIZABLE, verdict());
    }

    /** Found by the simulation test: a failed compare-and-set reveals an unobserved write's revision. */
    @Test
    void aFailedCompareAndSetRevealsTheRevisionOfAnUnobservedWrite() {
        write("a", 5, 0, 1);
        unknownWrite("b", 2);
        cas(5, "x", Outcome.FAIL, 8, 3, 4); // b took effect at revision 8; nobody has read b.
        cas(8, "c", Outcome.OK, 9, 5, 6);
        read("c", 9, 7, 8);
        assertEquals(Verdict.LINEARIZABLE, verdict());

        ops.clear();
        write("a", 5, 0, 1);
        unknownWrite("b", 2);
        cas(5, "x", Outcome.FAIL, 8, 3, 4);
        cas(7, "c", Outcome.OK, 9, 5, 6); // b's revision is 8, not 7.
        assertEquals(Verdict.NOT_LINEARIZABLE, verdict());
    }

    @Test
    void aValueAtTwoRevisionsMeansAWriteWasAppliedTwice() {
        write("a", 5, 0, 1);
        read("a", 9, 2, 3);
        final Result result = LinearizabilityChecker.check(ops, BUDGET_MS);
        assertEquals(Verdict.NOT_LINEARIZABLE, result.verdict());
        assertTrue(result.explanation().contains("applied twice"), result.explanation());
    }

    @Test
    void aReadOfAValueNobodyWroteIsNotLinearizable() {
        read("ghost", 3, 0, 1);
        assertEquals(Verdict.NOT_LINEARIZABLE, verdict());
    }

    @Test
    void revisionsMustIncreaseInWriteOrder() {
        write("a", 9, 0, 1);
        write("b", 5, 2, 3); // Strictly after a, but at a lower log index.
        assertEquals(Verdict.NOT_LINEARIZABLE, verdict());
    }

    @Test
    void compareAndSetMustSeeTheCurrentRevision() {
        write("a", 5, 0, 1);
        write("b", 7, 2, 3);
        cas(5, "c", Outcome.OK, 9, 4, 5); // Revision 5 was already overwritten.
        assertEquals(Verdict.NOT_LINEARIZABLE, verdict());
    }

    @Test
    void failedCompareAndSetMustReportTheCurrentRevision() {
        write("a", 5, 0, 1);
        cas(3, "c", Outcome.FAIL, 4, 2, 3);
        assertEquals(Verdict.NOT_LINEARIZABLE, verdict());

        ops.clear();
        write("a", 5, 0, 1);
        cas(5, "c", Outcome.FAIL, 5, 2, 3); // Revision matched, so it must not fail.
        assertEquals(Verdict.NOT_LINEARIZABLE, verdict());
    }

    @Test
    void compareAndSetOnAnAbsentRegister() {
        cas(0, "a", Outcome.OK, 4, 0, 1);
        cas(0, "b", Outcome.FAIL, 4, 2, 3);
        read("a", 4, 4, 5);
        assertEquals(Verdict.LINEARIZABLE, verdict());
    }

    @Test
    void keysAreCheckedIndependently() {
        add(Kind.WRITE, "x", "a", 0, Outcome.OK, 5, 0, 1);
        add(Kind.WRITE, "y", "b", 0, Outcome.OK, 6, 2, 3);
        add(Kind.READ, "x", "a", 0, Outcome.OK, 5, 4, 5);
        add(Kind.READ, "y", null, 0, Outcome.OK, 0, 6, 7);
        final Result result = LinearizabilityChecker.check(ops, BUDGET_MS);
        assertEquals(Verdict.NOT_LINEARIZABLE, result.verdict());
        assertEquals("y", result.key());
    }

    @Test
    void historiesMustWriteDistinctValues() {
        write("a", 5, 0, 1);
        write("a", 7, 2, 3);
        assertThrows(IllegalArgumentException.class, () -> LinearizabilityChecker.check(ops, BUDGET_MS));
    }

    /**
     * Soundness: histories recorded from a simulated linearizable register, with concurrent clients
     * and operations whose replies are lost, are always accepted.
     */
    @Test
    void historiesOfARealRegisterAreAlwaysLinearizable() {
        for (int s = 0; s < 300; s++) {
            final int seed = s;
            final List<Op> history = Simulation.run(new SplittableRandom(seed), 5, 3, 120);
            final Result result = LinearizabilityChecker.check(history, BUDGET_MS);
            assertEquals(Verdict.LINEARIZABLE, result.verdict(), () -> "seed " + seed + ": " + result.explanation());
        }
    }

    /** The search agrees with trying every order, on small random (mostly invalid) histories. */
    @Test
    void agreesWithBruteForceOnSmallHistories() {
        int linearizable = 0;
        int notLinearizable = 0;
        for (int seed = 0; seed < 20_000; seed++) {
            final List<Op> history = BruteForce.randomHistory(new SplittableRandom(seed));
            final boolean expected = BruteForce.isLinearizable(history);
            final Verdict verdict = LinearizabilityChecker.check(history, BUDGET_MS).verdict();
            assertEquals(expected ? Verdict.LINEARIZABLE : Verdict.NOT_LINEARIZABLE, verdict, "seed " + seed + ": " + history);
            if (expected) {
                linearizable++;
            } else {
                notLinearizable++;
            }
        }
        assertTrue(linearizable > 1_000 && notLinearizable > 1_000, linearizable + " / " + notLinearizable);
    }
}
