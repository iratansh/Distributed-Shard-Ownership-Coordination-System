package dsoc.chaos.lease;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dsoc.chaos.lease.LeaseChecker.Grant;
import dsoc.chaos.lease.LeaseChecker.Write;
import java.util.List;
import org.junit.jupiter.api.Test;

class LeaseCheckerTest {

    private static final long MS = 1_000_000;

    @Test
    void handOversWithoutOverlapPass() {
        final List<Grant> grants = List.of(
                new Grant("r", 5, "a", 0, 900 * MS),
                new Grant("r", 9, "b", 1_200 * MS, 2_000 * MS));
        final List<Write> writes = List.of(
                new Write("r", 5, "a", 100 * MS),
                new Write("r", 9, "b", 1_300 * MS));
        assertEquals(List.of(), LeaseChecker.check(grants, writes));
    }

    @Test
    void overlappingValidityIsReported() {
        final List<Grant> grants = List.of(
                new Grant("r", 5, "a", 0, 1_500 * MS),
                new Grant("r", 9, "b", 1_200 * MS, 2_000 * MS));
        final List<String> violations = LeaseChecker.check(grants, List.of());
        assertEquals(1, violations.size());
        assertTrue(violations.get(0).contains("300 ms"), violations.get(0));
    }

    @Test
    void aStaleWriteAfterANewerOneIsReported() {
        final List<Grant> grants = List.of(
                new Grant("r", 5, "a", 0, 900 * MS),
                new Grant("r", 9, "b", 1_200 * MS, 2_000 * MS));
        final List<Write> writes = List.of(
                new Write("r", 9, "b", 1_300 * MS),
                new Write("r", 5, "a", 1_400 * MS)); // a woke from a pause.
        assertEquals(1, LeaseChecker.check(grants, writes).size());
    }

    @Test
    void writesWithUngrantedTokensAndDoubleGrantsAreReported() {
        final List<Grant> grants = List.of(
                new Grant("r", 5, "a", 0, 900 * MS),
                new Grant("r", 5, "b", 0, 900 * MS));
        final List<Write> writes = List.of(new Write("r", 7, "c", 100 * MS));
        assertEquals(2, LeaseChecker.check(grants, writes).size());
    }

    @Test
    void resourcesAreIndependent() {
        final List<Grant> grants = List.of(
                new Grant("r", 5, "a", 0, 900 * MS),
                new Grant("s", 6, "b", 100 * MS, 2_000 * MS));
        assertEquals(List.of(), LeaseChecker.check(grants, List.of()));
    }
}
