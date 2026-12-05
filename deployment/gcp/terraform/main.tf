# Three dsoc nodes on Compute Engine (ROADMAP M11, ADR-0006, ADR-0014).
#
# Everything a cluster needs is created here and removed by `terraform destroy`, including the
# data disks. Only the enabled APIs are left behind (disabling them on destroy would break a
# later `apply`), and they cost nothing by themselves.

locals {
  services = [
    "compute.googleapis.com",
    "artifactregistry.googleapis.com",
    "iap.googleapis.com",
    "billingbudgets.googleapis.com",
    "cloudresourcemanager.googleapis.com", # project number, for the budget
    "logging.googleapis.com",
    "monitoring.googleapis.com",
  ]

  subnet_cidr  = "10.10.0.0/24"
  peer_port    = 7001
  client_port  = 8001
  metrics_port = 9001

  # GCE internal DNS name of node i (zonal DNS): no IP addresses anywhere.
  node_names = [for i in range(1, var.node_count + 1) : "dsoc-${i}"]
  node_dns   = [for name in local.node_names : "${name}.${var.zone}.c.${var.project_id}.internal"]
  members    = join(",", [for i, dns in local.node_dns : "${i + 1}@${dns}:${local.peer_port}"])

  image = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.dsoc.repository_id}/dsoc-node:${var.image_tag}"
}

resource "google_project_service" "apis" {
  for_each           = toset(local.services)
  service            = each.value
  disable_on_destroy = false
}

# ---- Network: custom-mode VPC, one subnet, no external IPs on nodes ----

resource "google_compute_network" "dsoc" {
  name                    = "dsoc"
  auto_create_subnetworks = false
  depends_on              = [google_project_service.apis]
}

resource "google_compute_subnetwork" "dsoc" {
  name          = "dsoc-${var.region}"
  network       = google_compute_network.dsoc.id
  region        = var.region
  ip_cidr_range = local.subnet_cidr
  # Artifact Registry, Logging and Monitoring without leaving Google's network.
  private_ip_google_access = true
}

# Outbound internet for VMs without external IPs (Ubuntu packages). Billed per VM-hour plus
# processed bytes; see docs/deployment.md.
resource "google_compute_router" "dsoc" {
  name    = "dsoc-router"
  network = google_compute_network.dsoc.id
  region  = var.region
}

resource "google_compute_router_nat" "dsoc" {
  name                               = "dsoc-nat"
  router                             = google_compute_router.dsoc.name
  region                             = var.region
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "ALL_SUBNETWORKS_ALL_IP_RANGES"

  log_config {
    enable = true
    filter = "ERRORS_ONLY"
  }
}

# Peer, client and metrics ports, only from inside the subnet.
resource "google_compute_firewall" "internal" {
  name          = "dsoc-internal"
  network       = google_compute_network.dsoc.id
  direction     = "INGRESS"
  source_ranges = [local.subnet_cidr]
  target_tags   = ["dsoc-node"]

  allow {
    protocol = "tcp"
    ports    = [tostring(local.peer_port), tostring(local.client_port), tostring(local.metrics_port)]
  }
  allow {
    protocol = "icmp"
  }
}

# SSH, and tunnels to the client and metrics ports, only through Identity-Aware Proxy.
resource "google_compute_firewall" "iap" {
  name          = "dsoc-iap"
  network       = google_compute_network.dsoc.id
  direction     = "INGRESS"
  source_ranges = ["35.235.240.0/20"]
  target_tags   = ["dsoc-node"]

  allow {
    protocol = "tcp"
    ports    = ["22", tostring(local.client_port), tostring(local.metrics_port)]
  }
}

# ---- Images ----

resource "google_artifact_registry_repository" "dsoc" {
  repository_id = "dsoc"
  location      = var.region
  format        = "DOCKER"
  description   = "dsoc node images"
  depends_on    = [google_project_service.apis]

  # Keep storage under the free 0.5 GB: only the newest few images.
  cleanup_policies {
    id     = "keep-recent"
    action = "KEEP"
    most_recent_versions {
      keep_count = 3
    }
  }
  cleanup_policies {
    id     = "delete-rest"
    action = "DELETE"
    condition {
      tag_state = "ANY"
    }
  }
}

# ---- Nodes ----

resource "google_service_account" "node" {
  account_id   = "dsoc-node"
  display_name = "dsoc node VMs"
}

resource "google_project_iam_member" "node" {
  for_each = toset([
    "roles/artifactregistry.reader",
    "roles/logging.logWriter",
    "roles/monitoring.metricWriter",
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.node.email}"
}

resource "google_compute_disk" "data" {
  count = var.node_count
  name  = "${local.node_names[count.index]}-data"
  type  = "pd-balanced"
  zone  = var.zone
  size  = var.data_disk_gb

  depends_on = [google_project_service.apis]
}

resource "google_compute_instance" "node" {
  count        = var.node_count
  name         = local.node_names[count.index]
  machine_type = var.machine_type
  zone         = var.zone
  tags         = ["dsoc-node"]

  allow_stopping_for_update = true

  boot_disk {
    initialize_params {
      image = "ubuntu-os-cloud/ubuntu-2404-lts-amd64"
      size  = 10
      type  = "pd-balanced"
    }
  }

  attached_disk {
    source      = google_compute_disk.data[count.index].id
    device_name = "dsoc-data"
  }

  network_interface {
    subnetwork = google_compute_subnetwork.dsoc.id
    # No access_config: no external IP.
  }

  service_account {
    email  = google_service_account.node.email
    scopes = ["cloud-platform"]
  }

  shielded_instance_config {
    enable_secure_boot = true
  }

  # Read by the startup script and by dsoc-run at every service start.
  metadata = {
    dsoc-node-id    = tostring(count.index + 1)
    dsoc-cluster-id = var.cluster_id
    dsoc-members    = local.members
    dsoc-image      = local.image
    dsoc-bootstrap  = tostring(var.bootstrap)
    enable-oslogin  = "TRUE"
    startup-script  = file("${path.module}/startup.sh")
  }

  depends_on = [google_project_iam_member.node, google_compute_router_nat.dsoc]
}
