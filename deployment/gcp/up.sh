#!/usr/bin/env bash
# Creates a new dsoc cluster on GCE and waits until it has a leader (docs/deployment.md).
#
# Usage: deployment/gcp/up.sh
# Needs: deployment/gcp/terraform/terraform.tfvars, gcloud logged in (including
# `gcloud auth application-default login` for Terraform), terraform, docker with buildx.
#
# Steps: apply with bootstrap=true (nodes format their new disks once the image exists),
# push the image, wait for a leader, then apply again with bootstrap=false so that a node
# whose disk is later replaced refuses to start instead of rejoining with empty storage.
set -euo pipefail
cd "$(dirname "$0")/../.."
tf() { terraform -chdir=deployment/gcp/terraform "$@"; }

tag=$(git rev-parse --short HEAD)$(git diff --quiet HEAD || echo -dirty)

tf init -input=false >/dev/null
tf apply -var bootstrap=true -var "image_tag=$tag"
deployment/gcp/push-image.sh "$tag"

zone=$(tf output -raw zone)
nodes=$(tf output -json nodes | python3 -c 'import json, sys; print(" ".join(sorted(json.load(sys.stdin))))')
echo "waiting for every node to report a role (first boot installs Docker: a few minutes)..."
for _ in $(seq 1 60); do
    leaders=0; up=0
    for n in $nodes; do
        role=$(gcloud compute ssh "$n" --zone "$zone" --tunnel-through-iap --quiet \
                --command "curl -sf localhost:9001/metrics | grep '^dsoc_raft_is_leader '" 2>/dev/null \
            | awk '{ print $2 }') || true
        [ -n "$role" ] && up=$((up + 1))
        [ "$role" = "1" ] || [ "$role" = "1.0" ] && leaders=$((leaders + 1))
    done
    echo "  $up nodes up, $leaders leader(s)"
    if [ "$up" -eq "$(echo "$nodes" | wc -w)" ] && [ "$leaders" -eq 1 ]; then
        tf apply -auto-approve -var bootstrap=false -var "image_tag=$tag" >/dev/null
        echo "cluster is up; bootstrap turned off"
        exit 0
    fi
    sleep 10
done
echo "cluster did not form within 10 minutes; see docs/deployment.md (troubleshooting)" >&2
exit 1
