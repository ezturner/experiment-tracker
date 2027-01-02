output "r2_bucket_name" {
  description = "Cloudflare R2 bucket name."
  value       = module.r2.s3_bucket_name
}

output "r2_s3_endpoint" {
  description = "Cloudflare R2 S3-compatible endpoint URL."
  value       = module.r2.s3_endpoint
}

output "k8s_secret_name" {
  description = "Kubernetes Secret name passed to charts/experiment-tracker."
  value       = module.s3_secret.secret_name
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
  value       = module.s3_secret.trk_token
  sensitive   = true
}
