package dsoc.chaos.linearizability;

import dsoc.chaos.history.Op;
import dsoc.chaos.history.Op.Kind;
import dsoc.chaos.history.Op.Outcome;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.SplittableRandom;

/**
 * Simulates clients using a correct (linearizable) register store and records their history.
 * Each operation takes effect atomically at one instant between its invocation and completion,
 * and revisions are log indexes, as in the real system. Some replies are lost: those operations
 * are recorded with unknown outcomes, and either never take effect or take effect later, possibly
 * after the client has moved on.
 */
final class Simulation {

    private static final List<Kind> KINDS = List.of(Kind.READ, Kind.WRITE, Kind.CAS);

    private Simulation() {}

    private record Register(String value, long revision) {}

    private record Event(long time, long seq, Runnable action) {}

    static List<Op> run(SplittableRandom random, int clients, int keys, int opsPerClient) {
        final PriorityQueue<Event> events = new PriorityQueue<>(
                (a, b) -> a.time() != b.time() ? Long.compare(a.time(), b.time()) : Long.compare(a.seq(), b.seq()));
        final List<Op> history = new ArrayList<>();
        final Map<String, Register> store = new HashMap<>();
        final long[] logIndex = {0};
        final long[] seq = {0};
        final int[] nextId = {0};

        final class Client {
            final int id;
            final Map<String, Long> knownRevision = new HashMap<>();
            int issued;

            Client(int id) {
                this.id = id;
            }

            void schedule(long time, Runnable action) {
                events.add(new Event(time, seq[0]++, action));
            }

            void invokeNext(long now) {
                if (issued == opsPerClient) {
                    return;
                }
                issued++;
                final String key = "k" + random.nextInt(keys);
                final Kind kind = KINDS.get(random.nextInt(KINDS.size()));
                final String value = kind == Kind.READ ? null : "c" + id + "-" + issued;
                final long expected = kind == Kind.CAS
                        ? (random.nextInt(4) == 0 ? 0 : knownRevision.getOrDefault(key, 0L))
                        : 0;
                final long invoke = now + random.nextInt(5);
                final boolean replyLost = random.nextInt(20) == 0;
                final boolean applied = !replyLost || random.nextBoolean();
                final long linearize = invoke + 1 + random.nextInt(10);
                final long complete = linearize + 1 + random.nextInt(10);
                final int opId = nextId[0]++;
                final Object[] result = new Object[2]; // value read, revision

                if (applied) {
                    schedule(linearize, () -> {
                        final Register current = store.getOrDefault(key, new Register(null, 0));
                        switch (kind) {
                            case READ -> {
                                result[0] = current.value();
                                result[1] = current.revision();
                            }
                            case WRITE -> {
                                store.put(key, new Register(value, ++logIndex[0]));
                                result[1] = logIndex[0];
                            }
                            case CAS -> {
                                ++logIndex[0];
                                if (current.revision() == expected) {
                                    store.put(key, new Register(value, logIndex[0]));
                                    result[0] = Outcome.OK;
                                    result[1] = logIndex[0];
                                } else {
                                    result[0] = Outcome.FAIL;
                                    result[1] = current.revision();
                                }
                            }
                        }
                    });
                }
                if (replyLost) {
                    history.add(new Op(opId, id, kind, key, value, expected, Outcome.UNKNOWN, 0, invoke, Long.MAX_VALUE));
                    // The client gives up and moves on; the operation may still take effect later.
                    schedule(invoke + 3 + random.nextInt(8), () -> invokeNext(invoke + 3));
                    return;
                }
                schedule(complete, () -> {
                    final long revision = (Long) result[1];
                    final Op op = switch (kind) {
                        case READ -> new Op(opId, id, kind, key, (String) result[0], 0, Outcome.OK, revision, invoke, complete);
                        case WRITE -> new Op(opId, id, kind, key, value, 0, Outcome.OK, revision, invoke, complete);
                        case CAS -> new Op(opId, id, kind, key, value, expected, (Outcome) result[0], revision, invoke, complete);
                    };
                    history.add(op);
                    knownRevision.put(key, revision);
                    invokeNext(complete);
                });
            }
        }

        for (int c = 0; c < clients; c++) {
            final Client client = new Client(c);
            client.schedule(0, () -> client.invokeNext(0));
        }
        while (!events.isEmpty()) {
            events.poll().action().run();
        }
        return history;
    }
}
