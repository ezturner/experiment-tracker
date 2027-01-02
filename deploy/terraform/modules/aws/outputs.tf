output "database_url" {
  description = "PostgreSQL 17 connection URL with TLS (?sslmode=require by default; configurable via postgres_ssl_mode)."
  value       = local.database_url
  sensitive   = true
}

output "rds_endpoint" {
  description = "RDS PostgreSQL host:port endpoint."
  value       = aws_db_instance.postgres.endpoint
}

output "rds_address" {
  description = "RDS PostgreSQL DNS hostname."
  value       = aws_db_instance.postgres.address
}

output "rds_port" {
  description = "RDS PostgreSQL TCP port."
  value       = aws_db_instance.postgres.port
}

output "rds_security_group_id" {
  description = "Security Group ID attached to the RDS PostgreSQL instance."
  value       = aws_security_group.rds.id
}

output "s3_bucket_name" {
  description = "Name of the S3 object storage bucket."
  value       = aws_s3_bucket.objects.bucket
}

output "s3_bucket_arn" {
  description = "ARN of the S3 object storage bucket."
  value       = aws_s3_bucket.objects.arn
}

output "s3_endpoint" {
  description = "Regional HTTPS S3 API endpoint URL."
  value       = local.s3_endpoint
}

output "s3_region" {
  description = "AWS region hosting the S3 bucket."
  value       = local.s3_region
}

output "irsa_role_arn" {
  description = "ARN of the least-privilege EKS IRSA IAM Role (null when enable_irsa = false)."
  value       = var.enable_irsa ? aws_iam_role.irsa[0].arn : null
}

output "secrets_manager_arn" {
  description = "ARN of the AWS Secrets Manager secret containing TRK_DATABASE_URL and TRK_TOKEN (null when disabled)."
  value       = var.create_secrets_manager_secret ? aws_secretsmanager_secret.trk[0].arn : null
}

output "trk_token" {
  description = "Bearer token (TRK_TOKEN) configured for experiment-tracker clients."
  value       = local.trk_token
  sensitive   = true
}

output "helm_values" {
  description = "Non-secret structured Helm chart values map (including Wave 2 serviceAccount/s3 extensions) for charts/experiment-tracker."
  value = {
    mode           = "cluster"
    databaseSchema = var.database_schema
    serviceAccount = {
      create                       = true
      name                         = var.kubernetes_service_account_name
      automountServiceAccountToken = var.enable_irsa
      annotations = var.enable_irsa ? {
        "eks.amazonaws.com/role-arn" = aws_iam_role.irsa[0].arn
      } : {}
    }
    s3 = {
      authMode           = var.enable_irsa ? "irsa" : "secret"
      endpoint           = local.s3_endpoint
      bucket             = aws_s3_bucket.objects.bucket
      region             = local.s3_region
      prefix             = local.normalized_prefix
      virtualHostedStyle = true
      createBucket       = false
      sse                = var.s3_kms_key_arn != null ? "aws:kms" : "AES256"
      sseKmsKeyId        = var.s3_kms_key_arn != null ? var.s3_kms_key_arn : ""
    }
  }
}
