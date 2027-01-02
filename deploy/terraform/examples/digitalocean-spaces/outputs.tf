output "s3_config" {
  description = "Resolved DigitalOcean Spaces S3 configuration."
  value       = module.s3.s3_config
}

output "k8s_secret_name" {
  description = "Kubernetes Secret name passed to charts/experiment-tracker."
  value       = module.s3.secret_name
}

output "ca_configmap_name" {
  description = "Custom CA bundle ConfigMap name (null when ca_bundle_pem is empty)."
  value       = module.s3.ca_configmap_name
}

output "service_endpoint" {
  description = "Cluster-internal tracker Kubernetes Service URL."
  value       = module.helm.service_endpoint
}

output "helm_values_yaml" {
  description = "Rendered non-sensitive Helm chart values YAML passed to charts/experiment-tracker."
  value       = module.helm.helm_values_yaml
}

output "trk_token" {
  description = "Bearer token (TRK_TOKEN) for experiment-tracker API clients."
  value       = module.s3.trk_token
  sensitive   = true
}
