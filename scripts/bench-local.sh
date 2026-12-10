#!/usr/bin/env bash
# Runs dsoc-load against three dsoc-node processes on this machine (docs/performance.md).
#
# Usage: scripts/bench-local.sh <label> [clients ...]
#   NODE_OPTS  extra JVM options for the nodes (for example -XX:+UseZGC)
#   DURATION   measured seconds per run (default 20)
#   WARMUP     warm-up seconds per run (default 5)
#   MIX        operation mix (default write=60,read=30,cas=10)
#   OUT        results file (default docs/performance/local.tsv)
#
# One machine, loopback: relative costs, not cluster performance (docs/performance.md).
set -euo pipefail
cd "$(dirname "$0")/.."

label=${1:?usage: scripts/bench-local.sh <label> [clients ...]}
shift
clients=("$@")
[ ${#clients[@]} -eq 0 ] && clients=(1 4 16 64)
duration=${DURATION:-20}
warmup=${WARMUP:-5}
mix=${MIX:-write=60,read=30,cas=10}
out=${OUT:-docs/performance/local.tsv}

./gradlew -q :node:installDist :tools:installDist
work=$(mktemp -d "${TMPDIR:-/tmp}/dsoc-bench.XXXXXX")
pids=()
cleanup() {
    for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
    wait 2>/dev/null || true
    rm -rf "$work"
}
trap cleanup EXIT

members=""
for i in 1 2 3; do members+="member = $i@127.0.0.1:2700$i"$'\n'; done
for i in 1 2 3; do
    cat > "$work/n$i.conf" <<CONF
node_id = $i
cluster_id = bench
peer_listen = 127.0.0.1:2700$i
client_listen = 127.0.0.1:2800$i
metrics_listen = 127.0.0.1:2900$i
data_dir = $work/data$i
log_level = warn
$members
CONF
    DSOC_NODE_OPTS="${NODE_OPTS:-} -Xlog:gc,safepoint:file=$work/gc$i.log" \
        node/build/install/dsoc-node/bin/dsoc-node --config "$work/n$i.conf" --format > "$work/n$i.log" 2>&1 &
    pids+=($!)
done
sleep 8

for c in "${clients[@]}"; do
    tools/build/install/dsoc-echo/bin/dsoc-load \
        --cluster-id bench \
        --nodes 1@127.0.0.1:28001,2@127.0.0.1:28002,3@127.0.0.1:28003 \
        --metrics http://127.0.0.1:29001/metrics,http://127.0.0.1:29002/metrics,http://127.0.0.1:29003/metrics \
        --clients "$c" --duration "$duration" --warmup "$warmup" --mix "$mix" \
        --label "$label" --out "$out"
done

# Keep the stage, Raft and GC metrics of node 1 (the full Ratis export is large).
metrics_out="$(dirname "$out")/metrics-$label.txt"
curl -s http://127.0.0.1:29001/metrics | grep -Ei 'flush|sync|dsoc_|jvm_|process_|appendEntry|commit' | grep -v '^#' > "$metrics_out" || true
echo "node 1 metrics saved to $metrics_out"

# Stop-the-world time per node, for any collector: every safepoint ("Total: <n> ns"),
# which includes GC pauses and other VM operations.
echo "Stop-the-world pauses per node (from -Xlog:safepoint):"
for i in 1 2 3; do
    { grep -Eo 'Total: [0-9]+ ns' "$work/gc$i.log" || true; } | awk '{ print $2 / 1e6 }' | sort -n | awk -v node="$i" '
        { a[NR] = $1; s += $1 }
        END {
            if (NR == 0) { printf "  node %s: no safepoints logged\n", node; exit }
            p99 = int(NR * 0.99); if (p99 < 1) p99 = 1
            printf "  node %s: %d pauses, total %.0f ms, mean %.2f ms, p99 %.2f ms, max %.2f ms\n",
                node, NR, s, s / NR, a[p99], a[NR]
        }'
done
