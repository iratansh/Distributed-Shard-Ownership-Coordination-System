package dsoc.benchmarks;

import dsoc.net.protocol.Frame;
import dsoc.net.protocol.FrameDecoder;
import dsoc.net.protocol.FrameFormat;
import dsoc.net.protocol.FrameFormatException;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/** The ADR-0002 frame codec: header encoding and incremental decoding. */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(1)
@State(Scope.Thread)
public class CodecBenchmark {

    @Param({"64", "1024"})
    public int payloadBytes;

    private byte[] frames;
    private final byte[] header = new byte[FrameFormat.HEADER_SIZE];

    @Setup
    public void setUp() {
        final int frameSize = FrameFormat.HEADER_SIZE + payloadBytes;
        frames = new byte[frameSize * 16];
        for (int i = 0; i < 16; i++) {
            FrameFormat.encodeHeader(frames, i * frameSize, 3, payloadBytes);
        }
    }

    @Benchmark
    public byte[] encodeHeader() {
        FrameFormat.encodeHeader(header, 0, 3, payloadBytes);
        return header;
    }

    /** Append 16 frames' bytes and decode them all: per-frame cost is this divided by 16. */
    @Benchmark
    public void decode16Frames(Blackhole sink) throws FrameFormatException {
        final FrameDecoder decoder = new FrameDecoder();
        decoder.append(frames);
        Frame frame;
        while ((frame = decoder.next()) != null) {
            sink.consume(frame.payload());
        }
    }
}
