output "database_url" {
  description = "Cloud SQL PostgreSQL 17 connection URL."
  value       = local.database_url
  sensitive   = true
}

output "cloudsql_connection_name" {
  description = "Cloud SQL instance connection name (<project>:<region>:<instance>)."
  value       = google_sql_database_instance.postgres.connection_name
}

output "cloudsql_private_ip" {
  description = "Private IPv4 address of the Cloud SQL PostgreSQL 17 instance."
  value       = google_sql_database_instance.postgres.private_ip_address
}

output "gcs_bucket_name" {
  description = "Name of the GCS object storage bucket."
  value       = google_storage_bucket.objects.name
}

output "gcs_bucket_url" {
  description = "gs:// URL of the GCS object storage bucket."
  value       = google_storage_bucket.objects.url
}

output "s3_endpoint" {
  description = "GCS S3-interoperability HTTPS API endpoint."
  value       = local.s3_endpoint
}

output "s3_region" {
  description = "Lowercase GCS location passed as TRK_S3_REGION for SigV4 signing."
  value       = local.s3_region
}

output "service_account_email" {
  description = "Email of the dedicated GCP Service Account scoped to the GCS bucket."
  value       = google_service_account.trk.email
}

output "hmac_access_id" {
  description = "GCS S3-interoperability HMAC Access ID (null when create_hmac_key = false)."
  value       = var.create_hmac_key ? google_storage_hmac_key.s3_interop[0].access_id : null
  sensitive   = true
}

output "hmac_secret" {
  description = "GCS S3-interoperability HMAC Secret Key (null when create_hmac_key = false)."
  value       = var.create_hmac_key ? google_storage_hmac_key.s3_interop[0].secret : null
  sensitive   = true
}

output "trk_token" {
  description = "Bearer token (TRK_TOKEN) configured for experiment-tracker clients."
  value       = local.trk_token
  sensitive   = true
}

output "secret_manager_secret_ids" {
  description = "Map of Google Secret Manager logical names to resource IDs."
  value       = { for k, v in google_secret_manager_secret.trk : k => v.id }
}

output "helm_values" {
  description = "Structured Helm chart values map (including Wave 2 serviceAccount/s3 extensions) for charts/experiment-tracker."
  sensitive   = true
  value = {
    mode           = "cluster"
    databaseSchema = var.database_schema
    serviceAccount = {
      create                       = true
      name                         = var.kubernetes_service_account_name
      automountServiceAccountToken = var.enable_workload_identity
      annotations = var.enable_workload_identity ? {
        "iam.gke.io/gcp-service-account" = google_service_account.trk.email
      } : {}
    }
    s3 = {
      authMode           = var.create_hmac_key ? "secret" : "workloadIdentity"
      endpoint           = local.s3_endpoint
      bucket             = google_storage_bucket.objects.name
      region             = local.s3_region
      virtualHostedStyle = false
      createBucket       = false
    }
  }
}
