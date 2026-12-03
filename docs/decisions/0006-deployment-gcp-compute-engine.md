# ADR-0006: Deploy on Google Compute Engine instead of AWS EC2

- **Status:** Accepted
- **Date:** 2026-12-02

## Context

AGENTS.md §7 targeted a three-node cluster on AWS EC2. On 2026-12-02 the project owner decided to deploy on Google Cloud Platform instead. The deployment requirements are unchanged:

- one node per machine, on private networking;
- reproducible provisioning;
- no hardcoded IPs;
- no managed services as core dependencies;
- costs documented and alerted on before provisioning.

## Problem

How do the AWS-specific parts of the plan map onto GCP?

## Considered alternatives

1. **AWS EC2 (previous plan).**
2. **GCP Compute Engine (GCE) VMs.** The direct equivalent of EC2: we deploy and operate the processes ourselves.
3. **GKE (managed Kubernetes).** Adds a large managed control plane and hides the process and network behaviour we want to observe and break. Ruled out by AGENTS.md §7.
4. **Cloud Run.** No persistent local disk and instances that come and go. Unsuitable for Raft replicas.

## Decision

Option 2: **three GCE VMs**, one node per VM.

| Concern | AWS plan | GCP choice |
|---------|----------|------------|
| Compute | 3 small EC2 instances | 3 e2-series VMs. e2-small (2 GB) is the likely minimum for a JVM plus Ratis; e2-micro (1 GB) is too tight. Final size is decided in the cost estimate. |
| OS | Ubuntu or similar | Ubuntu 24.04 LTS, matching CI and the dev image. Nodes run from our JRE container image. |
| Placement | — | One zone at first. Traffic between zones is billed and adds latency; a multi-zone layout is a later experiment. |
| Private network | VPC + security groups | Custom-mode VPC, one subnet. VMs have no external IPs. Firewall rules, selected by network tag, allow the peer and client ports only from the subnet. |
| Admin access | SSH / bastion | SSH through IAP TCP forwarding: the firewall allows port 22 only from `35.235.240.0/20`. |
| Node addresses | EC2 private DNS | GCE internal DNS (`<instance>.<zone>.c.<project>.internal`) in `member` entries. |
| Persistent storage | EBS | A Persistent Disk (`pd-balanced`) per VM for `data_dir`. It is network-attached, so fsync latency is measured. |
| Image pulls | — | Artifact Registry over Private Google Access. Cloud NAT only if other outbound access is needed, since NAT is billed. |
| Provisioning | — | `gcloud` CLI scripts in `deployment/gcp/`. Terraform can replace them later if scripts become unwieldy. |
| Cost control | AWS Budgets | A Cloud Billing budget with alert thresholds, created before any VM. Use Free Trial or other credits where available. |
| Avoided managed services | EKS, MSK, ElastiCache | GKE, Cloud SQL, Memorystore, Pub/Sub, Spanner, Cloud Run. |

Metrics use self-hosted Prometheus and Grafana, as AGENTS.md specifies, not Google Cloud Managed Service for Prometheus.

## Tradeoffs

- **Burstable CPUs.** e2 machine types share physical cores and can burst. Latency measurements on them are noisy, and busy-polling designs would be throttled. Benchmark runs that need stable CPUs may temporarily use a non-shared type (for example `e2-standard-2`), and the results must say which machine type was used.
- **Network-attached disks.** Persistent Disk adds latency to every fsync, which sits directly on the Raft commit path. It is measured in the performance milestone rather than assumed.
- **Budgets alert but do not cap.** A Cloud Billing budget sends notifications; it does not stop spending. Stopping VMs when idle is a manual or scripted step. Stopped VMs still incur disk charges.
- **Architecture.** e2 VMs are x86-64, while the development machine is Apple Silicon (arm64). Benchmark numbers from the development machine do not count as deployment numbers (as already noted in ADR-0001).

## Consequences

- AGENTS.md §2, §3, §7, §9, §11 and §12 and ROADMAP's deployment milestone refer to GCP and GCE.
- `deployment/aws/` in the planned repository layout becomes `deployment/gcp/`.
- Failure injection on the real cluster uses `iptables` and `tc` on the VMs themselves. VPC firewall changes take effect too slowly and too coarsely to simulate partitions precisely.
- Cost figures are recorded in the deployment documentation before provisioning. No figures are given here because prices change.
