#!/bin/bash
# Run on a node VM (bench-gce.sh pipes it over SSH): CPU, TCP retransmits, stop-the-world
# pauses of the running JVM, and the node's flush, Raft and JVM metrics.
echo "# host $(hostname) nproc $(nproc)"
head -1 /proc/stat | awk '{ t = 0; for (i = 2; i <= NF; i++) t += $i
    printf "# cpu since boot: user %.1f%% system %.1f%% iowait %.1f%% steal %.1f%% idle %.1f%%\n",
        100 * $2 / t, 100 * $4 / t, 100 * $6 / t, 100 * $9 / t, 100 * $5 / t }'
nstat -az 2>/dev/null | grep -E "TcpOutSegs |TcpRetransSegs|TcpExtTCPTimeouts" | sed 's/^/# /'
# Safepoints of the running JVM only (older JVMs' logs are rotated to gc.log.N).
sudo grep -Eo 'Total: [0-9]+ ns' /var/lib/dsoc/gc.log | awk '{ print $2 / 1e6 }' | sort -n \
    | awk '{ a[NR] = $1; s += $1 }
        END { p = int(NR * 0.99); if (p < 1) p = 1
              if (NR) printf "# safepoints: %d, total %.0f ms, mean %.2f ms, p99 %.2f ms, max %.2f ms\n",
                  NR, s, s / NR, a[p], a[NR] }'
curl -sf localhost:9001/metrics | grep -Ei 'flush|sync|dsoc_|jvm_|process_|appendEntry|commit' | grep -v '^#'
