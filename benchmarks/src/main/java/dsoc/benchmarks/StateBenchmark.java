package dsoc.benchmarks;

import com.google.protobuf.ByteString;
import dsoc.consensus.state.CoordinationState;
import dsoc.protocol.statemachine.v1.Command;
import dsoc.protocol.statemachine.v1.CommandResult;
import dsoc.protocol.statemachine.v1.OpenSession;
import dsoc.protocol.statemachine.v1.RegisterWrite;
import dsoc.protocol.statemachine.v1.SessionRef;
import dsoc.protocol.statemachine.v1.StateSnapshot;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/** The deterministic state machine's apply and snapshot costs, without Ratis. */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(1)
@State(Scope.Thread)
public class StateBenchmark {

    private CoordinationState state;
    private long index;
    private long sequence;
    private long session;
    private final Command[] templates = new Command[1024];
    private CoordinationState large;

    @Setup(Level.Trial)
    public void setUp() {
        final ByteString value = ByteString.copyFrom(new byte[100]);
        for (int i = 0; i < templates.length; i++) {
            templates[i] = Command.newBuilder()
                    .setRegisterWrite(RegisterWrite.newBuilder().setKey("k" + (i % 1000)).setValue(value))
                    .build();
        }
        state = new CoordinationState();
        session = 1;
        state.apply(++index, ByteBuffer.wrap(Command.newBuilder()
                .setOpenSession(OpenSession.newBuilder().setTimeoutMs(60_000)).build().toByteArray()));
        large = new CoordinationState();
        for (int i = 0; i < 10_000; i++) {
            large.apply(i + 1, ByteBuffer.wrap(Command.newBuilder()
                    .setRegisterWrite(RegisterWrite.newBuilder().setKey("key-" + i).setValue(value)).build().toByteArray()));
        }
    }

    // Both apply benchmarks encode their command per call, as a client would, so their difference
    // is the cost of session handling alone.

    /** Encode, decode and apply one 100-byte register write without a session. */
    @Benchmark
    public CommandResult applyWrite() {
        final byte[] bytes = templates[(int) (index & 1023)].toBuilder().build().toByteArray();
        return state.apply(++index, ByteBuffer.wrap(bytes));
    }

    /** The same inside a client session (records the result, for retries). */
    @Benchmark
    public CommandResult applyWriteInSession() {
        final byte[] bytes = templates[(int) (index & 1023)].toBuilder()
                .setSession(SessionRef.newBuilder().setSessionId(session).setSequence(++sequence))
                .build()
                .toByteArray();
        return state.apply(++index, ByteBuffer.wrap(bytes));
    }

    /** Capture and encode a snapshot of 10,000 registers. */
    @Benchmark
    public byte[] snapshot10kRegisters() {
        return large.toSnapshot().toByteArray();
    }

    /** Decode and rebuild a state of 10,000 registers. */
    @Benchmark
    public CoordinationState restore10kRegisters() throws Exception {
        return CoordinationState.fromSnapshot(StateSnapshot.parseFrom(large.toSnapshot().toByteArray()));
    }
}
