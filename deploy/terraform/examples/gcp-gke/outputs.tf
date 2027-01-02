output "cloudsql_connection_name" {
  description = "Cloud SQL PostgreSQL 17 instance connection name."
  value       = module.gcp.cloudsql_connection_name
}

output "cloudsql_private_ip" {
  description = "Private IPv4 address of Cloud SQL PostgreSQL 17."
  value       = module.gcp.cloudsql_private_ip
}

output "gcs_bucket_name" {
  description = "GCS object storage bucket name."
  value       = module.gcp.gcs_bucket_name
}

output "service_account_email" {
  description = "Dedicated GCP Service Account email scoped to the GCS bucket."
  value       = module.gcp.service_account_email
}

output "secret_manager_secret_ids" {
  description = "Google Secret Manager secret resource IDs."
  value       = module.gcp.secret_manager_secret_ids
}

output "service_endpoint" {
  description = "Cluster-internal tracker Kubernetes Service URL."
  value       = module.helm.service_endpoint
}

output "trk_token" {
  description = "Bearer token (TRK_TOKEN) for experiment-tracker API clients."
  value       = module.gcp.trk_token
  sensitive   = true
}
