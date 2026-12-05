# ADR-0014: Terraform for the GCE deployment, and GCP services where needed

- **Status:** Accepted
- **Date:** 2026-12-03
- **Amends:** [ADR-0006](0006-deployment-gcp-compute-engine.md) (provisioning tool, managed services)

## Context

ADR-0006 planned `gcloud` scripts in `deployment/gcp/`, mentioning Terraform as a possible later replacement, and avoided managed services as core dependencies. Two things changed before any provisioning:

- The project owner asked for Terraform, so the cluster can be created and deleted with one command each. The cluster is paid for from free-trial credits, so it should only exist while it is being used.
- AGENTS.md §7 now says to use whatever GCP services are needed to deploy the system we built. Credits and budget alerts still come first.

## Problem

1. How is the GCE cluster provisioned so that teardown is complete and repeatable?
2. Which GCP services does it use beyond VMs, disks and a VPC?
3. How does a brand-new cluster format its storage without making a replaced disk dangerous?

## Considered alternatives

- **`gcloud` scripts (ADR-0006).** No extra tool, but every create step needs a matching delete step, and reruns need existence checks. Teardown that misses a disk keeps billing.
- **Terraform.** Declarative: `apply` converges, and `destroy` removes exactly what was created, including disks. State is a local file, which is enough for a single operator.
- **Container-Optimized OS instead of Ubuntu.** Docker is preinstalled, so the VMs would not need Cloud NAT. But debugging and failure drills (`iptables`, `tc`) are easier on Ubuntu, which also matches CI and ADR-0006.
- **Format storage whenever a node's disk is empty.** Simple, but a node whose disk was replaced would rejoin with empty storage under its old identity and could vote twice in a term (docs/operations.md).

## Decision

- **Terraform** in `deployment/gcp/terraform/`, with local state (ignored by git). It manages the project APIs, a custom-mode VPC and subnet with Private Google Access, Cloud Router and Cloud NAT, firewall rules, an Artifact Registry repository, a service account for the nodes, one Persistent Disk and one VM per node, and the billing budget.
- **Helper scripts:** `deployment/gcp/up.sh` creates the infrastructure, pushes the image and waits for a leader. `down.sh` runs `terraform destroy`. `push-image.sh` builds and pushes the image.
- **GCP services used:** Compute Engine, Persistent Disk, Cloud NAT (outbound access for Ubuntu packages), Artifact Registry (images), IAP (SSH and tunnels without external IPs), and Cloud Billing budgets. Metrics stay on self-hosted Prometheus and Grafana for now. Cloud Logging and Monitoring APIs are enabled and the nodes' service account may write to them, but no agent is installed yet; node logs go to journald.
- **Bootstrap is explicit.** Terraform's `bootstrap` variable (default `false`) is copied into instance metadata. A node formats its storage only when `bootstrap` is true and its data directory is empty. `up.sh` sets it while creating a cluster and clears it once a leader exists. Later, a node with a missing or replaced disk refuses to start until an operator follows the replacement procedure.
- **Nodes take their configuration from instance metadata:** node ID, cluster ID, member list (GCE internal DNS names) and image. A systemd unit runs the container, does not restart it after exit status 78 (removed from the group, ADR-0012), and retries everything else.

## Tradeoffs

- **Terraform state is local.** A second operator, or a lost laptop, would need the state moved to a GCS bucket. That is not needed yet.
- **Cloud NAT costs money even when idle** (per VM-hour and per NAT IP). It is the price of Ubuntu packages on VMs without external IPs; see the cost estimate in [docs/deployment.md](../deployment.md).
- **First boot downloads Docker** through NAT, so a new cluster takes a few minutes to form.
- **Destroy is total.** `down.sh` deletes the data disks with everything else. Clusters on credits are meant to be disposable; anything to keep must be copied off first.

## Consequences

- ROADMAP M11 now refers to Terraform. ADR-0006 stays in force for everything this ADR does not change: machine family, one zone, no external IPs, IAP, internal DNS names, and Persistent Disk.
- Cost figures, the steps to create and delete a cluster, and troubleshooting are in [docs/deployment.md](../deployment.md).
