package dsoc.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class FencingGuardTest {

    @Test
    void staleTokensAreRejectedOnceANewerOneWasSeen() {
        final FencingGuard guard = new FencingGuard();
        assertTrue(guard.admit("db", 5));
        assertTrue(guard.admit("db", 5), "the same holder may keep writing");
        assertTrue(guard.admit("db", 9));
        assertFalse(guard.admit("db", 5), "the old holder woke up too late");
        assertEquals(9, guard.highest("db"));
        assertTrue(guard.admit("other", 1), "resources are independent");
    }

    @Test
    void admittedTokensNeverDecreaseUnderConcurrency() throws Exception {
        final FencingGuard guard = new FencingGuard();
        final AtomicLong lastAdmitted = new AtomicLong();
        final List<Thread> threads = new ArrayList<>();
        final List<String> violations = new CopyOnWriteArrayList<>();
        for (int t = 0; t < 8; t++) {
            final int seed = t;
            threads.add(Thread.ofPlatform().start(() -> {
                final SplittableRandom random = new SplittableRandom(seed);
                for (int i = 0; i < 20_000; i++) {
                    final long token = 1L + random.nextInt(1_000);
                    synchronized (lastAdmitted) {
                        if (guard.admit("db", token)) {
                            if (token < lastAdmitted.get()) {
                                violations.add(token + " after " + lastAdmitted.get());
                            }
                            lastAdmitted.set(token);
                        }
                    }
                }
            }));
        }
        for (final Thread thread : threads) {
            thread.join();
        }
        assertEquals(List.of(), violations);
        assertEquals(guard.highest("db"), lastAdmitted.get());
    }
}
