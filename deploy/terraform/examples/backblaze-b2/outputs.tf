output "s3_config" {
  description = "Resolved Backblaze B2 S3 configuration (including extracted region)."
  value       = module.s3.s3_config
}

output "k8s_secret_name" {
  description = "Kubernetes Secret name passed to charts/experiment-tracker."
  value       = module.s3.secret_name
}

output "service_endpoint" {
  description = "Cluster-internal tracker Kubernetes Service URL."
  value       = module.helm.service_endpoint
}

output "trk_token" {
  description = "Bearer token (TRK_TOKEN) for experiment-tracker API clients."
  value       = module.s3.trk_token
  sensitive   = true
}
