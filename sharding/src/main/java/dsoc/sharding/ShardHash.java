package dsoc.sharding;

import java.nio.charset.StandardCharsets;

/**
 * The hash used for shard placement. It is part of the replicated state's behaviour and of the
 * client contract, so it is defined here exactly and must never change: FNV-1a over the UTF-8
 * bytes, followed by the SplitMix64 finalizer to spread the bits.
 */
public final class ShardHash {

    private static final long FNV_OFFSET = 0xcbf29ce484222325L;
    private static final long FNV_PRIME = 0x100000001b3L;

    private ShardHash() {}

    /** A 64-bit hash of the strings, separated by a zero byte (which UTF-8 text never contains). */
    public static long of(String... parts) {
        long hash = FNV_OFFSET;
        for (int i = 0; i < parts.length; i++) {
            if (i > 0) {
                hash = (hash ^ 0) * FNV_PRIME;
            }
            for (final byte b : parts[i].getBytes(StandardCharsets.UTF_8)) {
                hash = (hash ^ (b & 0xff)) * FNV_PRIME;
            }
        }
        return mix(hash);
    }

    /** SplitMix64's finalizer. */
    static long mix(long z) {
        z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
        z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
        return z ^ (z >>> 31);
    }

    /** The shard of {@code resource} in a map of {@code shardCount} shards. */
    public static int shardOf(String resource, int shardCount) {
        if (shardCount < 1) {
            throw new IllegalArgumentException("shard count must be positive");
        }
        return (int) Long.remainderUnsigned(of(resource), shardCount);
    }
}
