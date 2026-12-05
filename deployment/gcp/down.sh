#!/usr/bin/env bash
# Deletes the whole cluster, including its data disks, images and budget (docs/deployment.md).
# Terraform lists what it will delete and asks for confirmation.
set -euo pipefail
cd "$(dirname "$0")/../.."
terraform -chdir=deployment/gcp/terraform destroy "$@"
