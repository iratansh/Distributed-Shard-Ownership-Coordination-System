output "nodes" {
  description = "Node names and their internal DNS names (the addresses in member entries)."
  value       = zipmap(local.node_names, local.node_dns)
}

output "image" {
  description = "Image the nodes run; push it with deployment/gcp/push-image.sh."
  value       = local.image
}

output "image_repository" {
  description = "Artifact Registry repository for docker push."
  value       = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.dsoc.repository_id}"
}

output "zone" {
  value = var.zone
}

output "members" {
  description = "member list for clients: id@host:peer_port (clients use port 8001)."
  value       = local.members
}

output "cluster_id" {
  value = var.cluster_id
}
