package dsoc.benchmarks;

import dsoc.sharding.Rendezvous;
import dsoc.sharding.ShardHash;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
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

/** Shard placement: resource-to-shard hashing and rendezvous owner selection. */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(1)
@State(Scope.Thread)
public class PlacementBenchmark {

    @Param({"4", "64"})
    public int members;

    private List<String> memberNames;
    private int shard;

    @Setup
    public void setUp() {
        memberNames = new ArrayList<>();
        for (int i = 0; i < members; i++) {
            memberNames.add("worker-" + i);
        }
    }

    @Benchmark
    public int shardOf() {
        return ShardHash.shardOf("customer-" + (shard++ & 4095), 1024);
    }

    @Benchmark
    public Optional<String> rendezvousOwner() {
        return Rendezvous.owner("orders", shard++ & 1023, memberNames);
    }
}
