#!/usr/bin/env bash
# Failure drill on the GCE cluster (ROADMAP M11): kills the Raft leader's process (SIGKILL) while
# dsoc-load writes from the load-generator VM, and records how long clients saw no progress.
#
# Usage: deployment/gcp/drill-leader-kill.sh [kills]     (default 10)
# Per kill, the client-observed gap is the longest single request in the run: requests that
# were in flight at the crash wait for a new leader (election timeout 1-2 s) and the client's
# retry. The killed node is restarted by systemd and catches up before the next kill.
set -euo pipefail
cd "$(dirname "$0")/../.."
tf() { terraform -chdir=deployment/gcp/terraform "$@"; }

kills=${1:-10}
zone=$(tf output -raw zone)
image=$(tf output -raw image)
members=$(tf output -raw members)
cluster_id=$(tf output -raw cluster_id)
nodes=$(echo "$members" | sed 's/:7001/:8001/g')
hosts=$(echo "$members" | tr ',' '\n' | sed -E 's/^[0-9]+@(.*):7001$/\1/' | tr '\n' ' ')
out=docs/performance/drill-leader-kill.tsv
ssh_to() { gcloud compute ssh "$1" --zone "$zone" --tunnel-through-iap --quiet --command "$2" 2>/dev/null; }

# Prints the short name of the current leader, or nothing; and how many nodes answer.
leader() {
    ssh_to dsoc-load "for h in $hosts; do v=\$(curl -sf --max-time 2 http://\$h:9001/metrics | grep '^dsoc_raft_is_leader ' | cut -d' ' -f2); echo \"\$h \$v\"; done"
}

echo -e "kill\tleader\tops_per_s\terrors\tp50_ms\tp99_ms\tmax_ms" > "$out"
for i in $(seq 1 "$kills"); do
    # Wait until all nodes answer and there is exactly one leader.
    for _ in $(seq 1 30); do
        state=$(leader)
        up=$(echo "$state" | awk 'NF == 2' | wc -l)
        lead=$(echo "$state" | awk '$2 == "1" || $2 == "1.0" { print $1 }')
        [ "$up" -eq 3 ] && [ "$(echo "$lead" | grep -c .)" -eq 1 ] && break
        sleep 5
    done
    name=${lead%%.*}
    echo "kill $i: leader $name"

    ssh_to dsoc-load "sudo docker rm -f drill >/dev/null 2>&1; rm -f ~/bench/drill.tsv; mkdir -p ~/bench;
        sudo docker run -d --name drill --network host -v ~/bench:/out --entrypoint dsoc-load $image \
          --cluster-id $cluster_id --nodes $nodes --clients 8 --duration 30 --warmup 2 \
          --mix write=100 --label drill-$i --out /out/drill.tsv >/dev/null"
    sleep 12
    ssh_to "$name" "sudo docker kill dsoc-node >/dev/null"
    row=$(ssh_to dsoc-load "sudo docker wait drill >/dev/null; cat ~/bench/drill.tsv")
    echo "$row" | awk -F'\t' -v i="$i" -v l="$name" '$3 == "write" { printf "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", i, l, $4, $5, $6, $8, $10 }' | tee -a "$out"
done
echo "results in $out"
