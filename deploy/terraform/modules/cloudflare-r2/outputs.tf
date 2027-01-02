output "s3_endpoint" {
  description = "Cloudflare R2 S3-compatible HTTPS endpoint URL."
  value       = local.s3_endpoint
}

output "s3_region" {
  description = "Cloudflare R2 S3 signing region ('auto')."
  value       = "auto"
}

output "s3_bucket_name" {
  description = "Name of the Cloudflare R2 bucket."
  value       = cloudflare_r2_bucket.objects.name
}

output "s3_virtual_hosted_style" {
  description = "Whether virtual-hosted-style addressing is used (false for account-level R2 S3 endpoints)."
  value       = false
}

output "s3_create_bucket" {
  description = "Whether experiment-tracker should call CreateBucket at startup (false; bucket is managed by IaC)."
  value       = false
}

output "trk_token" {
  description = "Bearer token (TRK_TOKEN) configured for experiment-tracker clients."
  value       = local.trk_token
  sensitive   = true
}

output "helm_values" {
  description = "Structured Helm chart values map (including Wave 2 s3 extensions) for charts/experiment-tracker."
  sensitive   = true
  value = {
    mode           = "cluster"
    databaseSchema = var.database_schema
    s3 = {
      authMode           = "secret"
      endpoint           = local.s3_endpoint
      bucket             = cloudflare_r2_bucket.objects.name
      region             = "auto"
      virtualHostedStyle = false
      createBucket       = false
    }
  }
}
