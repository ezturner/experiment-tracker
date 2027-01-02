output "release_name" {
  description = "Installed Helm release name."
  value       = helm_release.experiment_tracker.name
}

output "namespace" {
  description = "Kubernetes namespace hosting the Helm release."
  value       = helm_release.experiment_tracker.namespace
}

output "status" {
  description = "Deployment status reported by Helm."
  value       = helm_release.experiment_tracker.status
}

output "chart_version" {
  description = "Deployed Helm chart version."
  value       = try(helm_release.experiment_tracker.metadata[0].version, null)
}

output "app_version" {
  description = "Deployed experiment-tracker application version."
  value       = try(helm_release.experiment_tracker.metadata[0].app_version, null)
}

output "service_endpoint" {
  description = "Cluster-internal Kubernetes Service DNS address for tracker API and UI traffic."
  value       = "http://${helm_release.experiment_tracker.name}.${helm_release.experiment_tracker.namespace}.svc.${var.router_cluster_domain}:8080"
}

output "helm_values_yaml" {
  description = "Rendered non-sensitive Helm chart values YAML document emitted by the module (matches charts/experiment-tracker/values.schema.json)."
  value       = local.helm_values_yaml
}
