package dsoc.consensus;

import dsoc.core.logging.Logger;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftGroupMemberId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;

/**
 * A replicated counter: a placeholder state machine that lets M3 exercise elections, replication
 * and recovery before the coordination state machine exists (ROADMAP M4).
 *
 * <p>Commands are UTF-8 strings. {@code INCREMENT} (a write) adds one and returns the new value;
 * {@code GET} (a read) returns the current value. Values are returned as decimal strings.
 *
 * <p>It keeps no snapshots, so a restarted server rebuilds the value by replaying its whole log.
 *
 * <p>Threading: Ratis applies entries one at a time, in log order, on its state-machine updater
 * thread; reads arrive on other Ratis threads. The value is an {@link AtomicLong} so reads see
 * each applied increment.
 */
public final class CounterStateMachine extends BaseStateMachine {

    public static final String INCREMENT = "INCREMENT";
    public static final String GET = "GET";

    private final AtomicLong value = new AtomicLong();
    private final Logger log;

    public CounterStateMachine(Logger log) {
        this.log = log;
    }

    public static Message command(String text) {
        return Message.valueOf(text);
    }

    /** Parses a reply produced by this state machine. */
    public static long parseValue(Message reply) {
        return Long.parseLong(reply.getContent().toString(StandardCharsets.UTF_8));
    }

    /** The value after the last applied entry. */
    public long value() {
        return value.get();
    }

    @Override
    public CompletableFuture<Message> applyTransaction(TransactionContext transaction) {
        final LogEntryProto entry = transaction.getLogEntry();
        final String command = entry.getStateMachineLogEntry().getLogData().toString(StandardCharsets.UTF_8);
        // Deterministic on every replica: the result depends only on the previous value and the entry.
        final CompletableFuture<Message> result;
        if (INCREMENT.equals(command)) {
            result = CompletableFuture.completedFuture(Message.valueOf(Long.toString(value.incrementAndGet())));
        } else {
            result = CompletableFuture.failedFuture(new IllegalArgumentException("unknown command: " + command));
        }
        updateLastAppliedTermIndex(entry.getTerm(), entry.getIndex());
        return result;
    }

    @Override
    public CompletableFuture<Message> query(Message request) {
        final String command = request.getContent().toString(StandardCharsets.UTF_8);
        if (GET.equals(command)) {
            return CompletableFuture.completedFuture(Message.valueOf(Long.toString(value.get())));
        }
        return CompletableFuture.failedFuture(new IllegalArgumentException("unknown query: " + command));
    }

    @Override
    public void notifyLeaderChanged(RaftGroupMemberId groupMemberId, RaftPeerId newLeaderId) {
        log.info("leader is now node {}", newLeaderId);
    }
}
