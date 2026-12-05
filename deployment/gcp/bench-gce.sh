#!/usr/bin/env bash
# Runs dsoc-load on the load-generator VM (terraform apply -var loadgen=true) against the GCE
# cluster, then copies the results into docs/performance/ (ROADMAP M11, docs/performance.md).
#
# Usage: deployment/gcp/bench-gce.sh <label> [clients ...]
#   DURATION, WARMUP, MIX as for scripts/bench-local.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
tf() { terraform -chdir=deployment/gcp/terraform "$@"; }

label=${1:?usage: deployment/gcp/bench-gce.sh <label> [clients ...]}
shift
clients=("$@")
[ ${#clients[@]} -eq 0 ] && clients=(1 4 16 64)
duration=${DURATION:-30}
warmup=${WARMUP:-10}
mix=${MIX:-write=60,read=30,cas=10}

zone=$(tf output -raw zone)
image=$(tf output -raw image)
members=$(tf output -raw members)
cluster_id=$(tf output -raw cluster_id)
nodes=$(echo "$members" | sed 's/:7001/:8001/g')
metrics=$(echo "$members" | tr ',' '\n' | sed -E 's/^[0-9]+@(.*):7001$/http:\/\/\1:9001\/metrics/' | paste -sd, -)
ssh_load() { gcloud compute ssh dsoc-load --zone "$zone" --tunnel-through-iap --quiet --command "$1"; }

remote=$(cat <<EOF
set -euo pipefail
registry=${image%%/*}
curl -sf -H 'Metadata-Flavor: Google' http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token \
  | python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])' \
  | sudo docker login -u oauth2accesstoken --password-stdin "https://\$registry" >/dev/null
sudo docker pull -q $image >/dev/null
mkdir -p ~/bench && rm -f ~/bench/$label.tsv ~/bench/$label.txt
for c in ${clients[*]}; do
  sudo docker run --rm --network host -v ~/bench:/out --entrypoint dsoc-load $image \
    --cluster-id $cluster_id --nodes $nodes --metrics $metrics \
    --clients \$c --duration $duration --warmup $warmup --mix $mix \
    --label $label --out /out/$label.tsv 2>&1 | grep -v '^WARNING\|TcpMetrics\|^INFO:\|SLF4J' | tee -a ~/bench/$label.txt
done
EOF
)
ssh_load "$remote"

mkdir -p docs/performance
gcloud compute scp --zone "$zone" --tunnel-through-iap --quiet \
    "dsoc-load:~/bench/$label.tsv" "dsoc-load:~/bench/$label.txt" docs/performance/

# Each node's flush, Raft and JVM metrics, and its stop-the-world pauses (safepoint log).
for n in $(tf output -json nodes | python3 -c 'import json, sys; print(" ".join(sorted(json.load(sys.stdin))))'); do
    gcloud compute ssh "$n" --zone "$zone" --tunnel-through-iap --quiet --command "bash -s" \
        < deployment/gcp/node-stats.sh > "docs/performance/metrics-$label-$n.txt"
done
echo "results in docs/performance/$label.tsv, $label.txt and metrics-$label-*.txt"
