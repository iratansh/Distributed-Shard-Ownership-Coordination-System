# Deployment on Google Compute Engine

How to create, use and delete a dsoc cluster on GCE (ROADMAP M11, [ADR-0006](decisions/0006-deployment-gcp-compute-engine.md), [ADR-0014](decisions/0014-terraform-and-gcp-services.md)). Everything is in `deployment/gcp/`.

**Status:** deployed once, on 2026-12-03, and deleted the same evening:

- `terraform apply` created everything, the nodes formatted their disks and formed a cluster on first boot, and switching off `bootstrap` updated metadata in place.
- Resizing the VMs restarted every node from its disk.
- `terraform destroy` removed everything.
- The steps of `up.sh` were run one at a time, with the load generator added (`-var loadgen=true`); the script itself has not yet been run end to end.

Results are in [performance.md](performance.md#gce-cluster-m11).

## What gets created

```
VPC "dsoc" (custom mode)
└── subnet 10.10.0.0/24, us-central1, Private Google Access
    ├── dsoc-1, dsoc-2, dsoc-3: e2-small, Ubuntu 24.04, no external IP
    │     boot disk 10 GB + data disk 10 GB (pd-balanced) at /var/lib/dsoc
    │     dsoc-node in Docker, ports 7001 (peers), 8001 (clients), 9001 (metrics)
    └── Cloud Router + Cloud NAT (outbound only)
Firewall: 7001/8001/9001 and ICMP from the subnet; 22/8001/9001 from IAP (35.235.240.0/20)
Artifact Registry "dsoc" (Docker), keeps the 3 newest images
Service account dsoc-node: read images, write logs and metrics
Billing budget with e-mail alerts
```

Nodes find each other by GCE internal DNS names (`dsoc-1.us-central1-a.c.<project>.internal`); no IP address appears in any configuration.

## Cost estimate

Prices are from the Cloud Billing Catalog API on 2026-12-03, for us-central1, on-demand, in CAD (the billing account's currency). Prices change; check the [pricing calculator](https://cloud.google.com/products/calculator) before relying on them. Cloud NAT prices were only available in USD and are converted at the rate implied by the compute prices (about 1.42).

| Item | Unit price | Quantity | Per month (730 h) |
|---|---|---|---:|
| e2-small: 0.5 vCPU (shared core) + 2 GiB | CA$0.031061 per vCPU-hour + CA$0.004163 per GiB-hour = CA$0.02386/h | 3 VMs | CA$52.25 |
| pd-balanced | CA$0.1424 per GiB-month | 3 × 20 GiB (boot + data) | CA$8.54 |
| Cloud NAT gateway | US$0.0014 per VM-hour | 3 VMs | ≈ CA$4.37 |
| Cloud NAT IP address | US$0.005 per hour | 1 | ≈ CA$5.20 |
| Cloud NAT data processing | US$0.045 per GiB | ~1 GiB on first boot (Docker) | ≈ CA$0.06 |
| Artifact Registry storage | first 0.5 GiB free | 3 images × ~120 MB | CA$0 |
| Traffic between nodes | free within a zone | | CA$0 |
| **Total, running all month** | | | **≈ CA$70** |
| Optional load generator: e2-standard-2 (2 vCPUs + 8 GiB) plus a 10 GiB boot disk | CA$0.0955/h | 1 VM | ≈ CA$71 (only while it exists) |

So the cluster costs about **CA$0.10 an hour, or CA$2.30 a day**, while it exists. `down.sh` deletes everything, after which it costs nothing. Stopping the VMs instead of deleting them still bills the disks and the NAT IP.

**Credits.** Google's free trial gives new accounts US$300 (about CA$410) for 90 days. Check the exact amount and the expiry date on the Billing console's *Credits* page. At the rate above, the credit outlasts the trial even if the cluster ran all the time; the 90-day expiry is the real limit. Free-tier `e2-micro` VMs (1 GB) are too small for a JVM with Ratis.

**Budget.** Terraform creates a monthly budget of CA$75 for the project, with e-mail alerts to the billing account's administrators at 25 %, 50 %, 90 % and 100 % of actual spend, and at 100 % of forecast spend. The budget **excludes credits**, so it tracks what the resources cost, not what is left to pay (that stays at zero while credits last). A budget only alerts; it never stops anything.

## Prerequisites

- A GCP project with billing enabled. Find the billing account with `gcloud billing projects describe <project>`.
- `gcloud`, logged in twice: `gcloud auth login` for the scripts, and `gcloud auth application-default login` for Terraform.
- Terraform ≥ 1.9, and Docker with `buildx` to build the linux/amd64 image on any machine.
- JDK 25, for building the distributions.

```sh
cp deployment/gcp/terraform/terraform.tfvars.example deployment/gcp/terraform/terraform.tfvars
# edit: project_id, billing_account (and budget_currency if the account is not in CAD)
```

## Create a cluster

```sh
deployment/gcp/up.sh
```

This takes about five minutes:

1. `terraform apply -var bootstrap=true` shows the plan and asks for confirmation. Creating everything takes a minute or two.
2. `push-image.sh` builds `dsoc-node` and the tools, builds the image for linux/amd64, and pushes it tagged with the git commit (and `latest`).
3. On first boot each VM formats and mounts its data disk, installs Docker, writes `/etc/dsoc/node.conf` from instance metadata, and starts the `dsoc-node` systemd unit. The unit retries every 10 s until the image exists, then formats the empty storage (bootstrap only) and starts the node.
4. `up.sh` polls each node's `/metrics` through IAP until all nodes report and exactly one is leader. It then applies again with `bootstrap=false`.

## Use it

```sh
gcloud compute ssh dsoc-1 --zone us-central1-a --tunnel-through-iap      # shell on a node
journalctl -u dsoc-node -f                                                # node logs (on the VM)
curl -s localhost:9001/metrics | grep dsoc_raft                           # role, term, applied index
sudo docker exec dsoc-node dsoc-admin --cluster-id dsoc-gcp --nodes 1@dsoc-1.us-central1-a.c.<project>.internal:8001 list
```

Clients and `dsoc-load` run inside the VPC, because clients follow leader redirects to internal DNS names. For benchmarks, add a load-generator VM and run the scripts from your machine:

```sh
terraform -chdir=deployment/gcp/terraform apply -var loadgen=true -var image_tag=<tag>   # adds dsoc-load (e2-standard-2)
deployment/gcp/bench-gce.sh <label> 1 4 16 64      # results and node metrics into docs/performance/
deployment/gcp/drill-leader-kill.sh 10             # kills the leader 10 times under load
```

## Deploy a new version

```sh
deployment/gcp/push-image.sh                 # tags the image with the current commit
terraform -chdir=deployment/gcp/terraform apply -var image_tag=<tag>
# then restart nodes one at a time, followers first, waiting for each to catch up:
gcloud compute ssh dsoc-2 --zone us-central1-a --tunnel-through-iap --command 'sudo systemctl restart dsoc-node'
```

Nodes read the image name from metadata at every service start.

## Delete the cluster

```sh
deployment/gcp/down.sh
```

Terraform lists everything it will delete (VMs, **data disks**, network, NAT, registry and images, service account, budget) and asks for confirmation. Only the enabled APIs remain; they cost nothing.

## Troubleshooting

| Symptom | Check |
|---|---|
| `up.sh` keeps waiting | `sudo journalctl -u google-startup-scripts` (first boot), then `journalctl -u dsoc-node` on the VM |
| Node logs `refusing to format` or `storage missing` | The bootstrap rules above: a node only formats while `bootstrap=true` and its data directory is empty. A replaced disk needs the node-replacement procedure in [operations.md](operations.md) |
| Image pull fails | Whether the image was pushed (`gcloud artifacts docker images list <repository>`), and whether the node's service account has `artifactregistry.reader` |
| Unit stopped and not restarting | Exit status 78: the node was removed from the group (ADR-0012) |
| `gcloud compute ssh` fails | Whether the IAP API is enabled, and the firewall rule `dsoc-iap` |
