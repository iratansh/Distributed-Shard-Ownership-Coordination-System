package dsoc.chaos.lease;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Checks what lease holders and a fenced resource observed (ROADMAP M7 exit criterion). All times
 * come from {@link System#nanoTime()} in one JVM. Check complete data only: with grants missing,
 * two grants that were not consecutive look consecutive.
 *
 * <ol>
 *   <li><b>Exclusive validity.</b> For consecutive grants on a resource, the earlier holder's
 *       validity window ends no later than the moment the next holder received its grant: two
 *       holders never both believe they may act.
 *   <li><b>Fencing.</b> The resource never accepted a write with a lower token after one with a
 *       higher token, and every accepted token was really granted.
 * </ol>
 */
public final class LeaseChecker {

    /**
     * One grant as its holder saw it.
     *
     * @param receivedNanos when the acquire response arrived
     * @param validUntilNanos when the holder's validity ended: the latest validity from the grant
     *     or a renewal, or earlier if it released the lease
     */
    public record Grant(String resource, long token, String holder, long receivedNanos, long validUntilNanos) {}

    /** A write the fenced resource accepted. */
    public record Write(String resource, long token, String holder, long acceptedNanos) {}

    private LeaseChecker() {}

    /** Returns every violation found (empty if none). */
    public static List<String> check(List<Grant> grants, List<Write> writes) {
        final List<String> violations = new ArrayList<>();
        final Map<String, TreeMap<Long, Grant>> byResource = new HashMap<>();
        for (final Grant grant : grants) {
            final Grant previous = byResource.computeIfAbsent(grant.resource(), r -> new TreeMap<>()).put(grant.token(), grant);
            if (previous != null && !previous.holder().equals(grant.holder())) {
                violations.add("token " + grant.token() + " granted to both " + previous.holder() + " and " + grant.holder());
            }
        }
        for (final TreeMap<Long, Grant> resourceGrants : byResource.values()) {
            Grant earlier = null;
            for (final Grant grant : resourceGrants.values()) {
                if (earlier != null && earlier.validUntilNanos() - grant.receivedNanos() > 0) {
                    violations.add(String.format(
                            "%s: %s (token %d) was still valid %d ms after %s (token %d) received its grant",
                            grant.resource(), earlier.holder(), earlier.token(),
                            TimeUnit.NANOSECONDS.toMillis(earlier.validUntilNanos() - grant.receivedNanos()),
                            grant.holder(), grant.token()));
                }
                earlier = grant;
            }
        }

        final Set<String> granted = grants.stream()
                .map(g -> g.resource() + "#" + g.token())
                .collect(Collectors.toCollection(HashSet::new));
        final Map<String, Long> highest = new HashMap<>();
        for (final Write write : writes.stream().sorted(Comparator.comparingLong(Write::acceptedNanos)).toList()) {
            if (!granted.contains(write.resource() + "#" + write.token())) {
                violations.add("accepted a write with token " + write.token() + " that was never granted: " + write);
            }
            final long seen = highest.getOrDefault(write.resource(), 0L);
            if (write.token() < seen) {
                violations.add("accepted token " + write.token() + " after token " + seen + ": " + write);
            }
            highest.put(write.resource(), Math.max(seen, write.token()));
        }
        return violations;
    }
}
