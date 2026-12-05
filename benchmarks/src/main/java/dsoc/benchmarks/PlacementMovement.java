package dsoc.benchmarks;

import dsoc.sharding.Rendezvous;
import dsoc.sharding.ShardHash;
import java.util.ArrayList;
import java.util.List;

/**
 * Measures how many shards change owner when a member joins a shard map: rendezvous hashing
 * (what the system uses, ADR-0011) against {@code hash(shard) mod n}, the naive alternative.
 *
 * <p>Deterministic: the same output every run. Usage: {@code PlacementMovement [shardCount] [maps]}.
 */
public final class PlacementMovement {

    private PlacementMovement() {}

    public static void main(String[] args) {
        final int shards = args.length > 0 ? Integer.parseInt(args[0]) : 1024;
        final int maps = args.length > 1 ? Integer.parseInt(args[1]) : 20;
        System.out.printf("shards per map %d, maps %d (different map names give different hashes)%n", shards, maps);
        System.out.println("join      rendezvous moved   modulo moved   ideal (1/(n+1))");
        for (int n = 2; n <= 8; n++) {
            long rendezvousMoved = 0;
            long moduloMoved = 0;
            for (int m = 0; m < maps; m++) {
                final String map = "map-" + m;
                final List<String> before = members(n);
                final List<String> after = members(n + 1);
                for (int shard = 0; shard < shards; shard++) {
                    if (!Rendezvous.owner(map, shard, before).equals(Rendezvous.owner(map, shard, after))) {
                        rendezvousMoved++;
                    }
                    final long h = ShardHash.of(map, Integer.toString(shard));
                    if (Long.remainderUnsigned(h, n) != Long.remainderUnsigned(h, n + 1)) {
                        moduloMoved++;
                    }
                }
            }
            final double total = (double) shards * maps;
            System.out.printf("%d -> %d    %6.2f %%          %6.2f %%        %6.2f %%%n",
                    n, n + 1, 100 * rendezvousMoved / total, 100 * moduloMoved / total, 100.0 / (n + 1));
        }
    }

    private static List<String> members(int n) {
        final List<String> members = new ArrayList<>();
        for (int i = 1; i <= n; i++) {
            members.add("worker-" + i);
        }
        return members;
    }
}
