# Optional load generator inside the VPC (ROADMAP M11 benchmarks). Clients follow leader
# redirects to internal DNS names, so load must come from inside the network, and from a VM of
# its own so that it does not compete with a node for CPU.

resource "google_compute_instance" "loadgen" {
  count        = var.loadgen ? 1 : 0
  name         = "dsoc-load"
  machine_type = var.loadgen_machine_type
  zone         = var.zone
  tags         = ["dsoc-load"]

  allow_stopping_for_update = true

  boot_disk {
    initialize_params {
      image = "ubuntu-os-cloud/ubuntu-2404-lts-amd64"
      size  = 10
      type  = "pd-balanced"
    }
  }

  network_interface {
    subnetwork = google_compute_subnetwork.dsoc.id
  }

  service_account {
    email  = google_service_account.node.email
    scopes = ["cloud-platform"]
  }

  shielded_instance_config {
    enable_secure_boot = true
  }

  metadata = {
    dsoc-image     = local.image
    dsoc-members   = local.members
    enable-oslogin = "TRUE"
    startup-script = <<-EOT
      #!/bin/bash
      set -euo pipefail
      if ! command -v docker >/dev/null; then
          apt-get update -q
          DEBIAN_FRONTEND=noninteractive apt-get install -y -q docker.io
      fi
    EOT
  }

  depends_on = [google_project_iam_member.node, google_compute_router_nat.dsoc]
}

# SSH to the load generator through IAP.
resource "google_compute_firewall" "iap_loadgen" {
  count         = var.loadgen ? 1 : 0
  name          = "dsoc-iap-load"
  network       = google_compute_network.dsoc.id
  direction     = "INGRESS"
  source_ranges = ["35.235.240.0/20"]
  target_tags   = ["dsoc-load"]

  allow {
    protocol = "tcp"
    ports    = ["22"]
  }
}
