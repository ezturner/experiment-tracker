output "rds_endpoint" {
  description = "RDS PostgreSQL 17 endpoint."
  value       = module.aws.rds_endpoint
}

output "s3_bucket_name" {
  description = "S3 object storage bucket name."
  value       = module.aws.s3_bucket_name
}

output "irsa_role_arn" {
  description = "IAM Role ARN annotated onto the Kubernetes ServiceAccount for EKS IRSA."
  value       = module.aws.irsa_role_arn
}

output "secrets_manager_arn" {
  description = "AWS Secrets Manager secret ARN holding TRK_DATABASE_URL and TRK_TOKEN."
  value       = module.aws.secrets_manager_arn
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
  value       = module.aws.trk_token
  sensitive   = true
}
