variable "project_id" {
  description = "GCP project to deploy into."
  type        = string
}

variable "billing_account" {
  description = "Billing account ID (XXXXXX-XXXXXX-XXXXXX) that the budget watches."
  type        = string
}

variable "region" {
  description = "Region for the subnet, Cloud NAT and Artifact Registry."
  type        = string
  default     = "us-central1"
}

variable "zone" {
  description = "Zone for all nodes (one zone: ADR-0006)."
  type        = string
  default     = "us-central1-a"
}

variable "node_count" {
  description = "Number of dsoc nodes; one VM each."
  type        = number
  default     = 3

  validation {
    condition     = var.node_count >= 1 && var.node_count <= 9
    error_message = "node_count must be between 1 and 9."
  }
}

variable "machine_type" {
  description = "VM type. e2-small (2 GB) is the smallest that fits a JVM with Ratis (ADR-0006)."
  type        = string
  default     = "e2-small"
}

variable "data_disk_gb" {
  description = "Size of each node's Persistent Disk for data_dir, in GB."
  type        = number
  default     = 10
}

variable "image_tag" {
  description = "Tag of the dsoc image in Artifact Registry. Nodes read it at every service start."
  type        = string
  default     = "latest"
}

variable "bootstrap" {
  description = <<-EOT
    True only while creating a new cluster: nodes then format empty storage on their first start.
    Leave false otherwise, so that a node whose disk was replaced refuses to start instead of
    rejoining with empty storage under its old identity (docs/operations.md).
  EOT
  type        = bool
  default     = false
}

variable "cluster_id" {
  description = "dsoc cluster_id, shared by all nodes and clients."
  type        = string
  default     = "dsoc-gcp"
}

variable "monthly_budget" {
  description = "Monthly budget amount, in the billing account's currency, for alert thresholds."
  type        = number
  default     = 75
}

variable "budget_currency" {
  description = "Currency of the billing account (the budget must use the same one)."
  type        = string
  default     = "CAD"
}

variable "loadgen" {
  description = "Create a load-generator VM (dsoc-load) in the same subnet, for benchmarks."
  type        = bool
  default     = false
}

variable "loadgen_machine_type" {
  description = "Load-generator VM type: two full vCPUs (not shared-core), so it is not the bottleneck."
  type        = string
  default     = "e2-standard-2"
}
