#!/usr/bin/env bash
# Builds the dsoc image for linux/amd64 and pushes it to the cluster's Artifact Registry.
#
# Usage: deployment/gcp/push-image.sh [tag]     (default tag: the current git commit)
# Needs: the Terraform deployment applied (it creates the repository), docker with buildx.
set -euo pipefail
cd "$(dirname "$0")/../.."

tag=${1:-$(git rev-parse --short HEAD)$(git diff --quiet HEAD || echo -dirty)}
repo=$(terraform -chdir=deployment/gcp/terraform output -raw image_repository)
registry=${repo%%/*}

./gradlew -q :node:installDist :tools:installDist

context=$(mktemp -d)
trap 'rm -rf "$context"' EXIT
cp -R node/build/install/dsoc-node "$context/dsoc-node"
cp -R tools/build/install/dsoc-echo "$context/dsoc-tools"

gcloud auth configure-docker "$registry" --quiet >/dev/null 2>&1
docker buildx build --platform linux/amd64 \
    -f deployment/docker/node.Dockerfile \
    -t "$repo/dsoc-node:$tag" -t "$repo/dsoc-node:latest" \
    --push "$context"

echo "pushed $repo/dsoc-node:$tag"
