variable "name_prefix" {
  description = "Resource name prefix (lowercase alphanumeric and hyphens, e.g. 'trk-prod')."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,38}[a-z0-9]$", var.name_prefix))
    error_message = "name_prefix must be 3-40 lowercase alphanumeric characters or hyphens, starting with a letter."
  }
}

variable "tags" {
  description = "Common tags applied to all taggable AWS resources."
  type        = map(string)
  default     = {}
}

# ------------------------------------------------------------------------------
# Networking & RDS PostgreSQL 17
# ------------------------------------------------------------------------------

variable "vpc_id" {
  description = "VPC ID where the RDS PostgreSQL security group will be created."
  type        = string
}

variable "subnet_ids" {
  description = "Private subnet IDs (minimum 2 across distinct Availability Zones) for the RDS DB subnet group."
  type        = list(string)

  validation {
    condition     = length(var.subnet_ids) >= 2
    error_message = "subnet_ids must contain at least 2 private subnets in distinct Availability Zones for RDS."
  }
}

variable "allowed_cidr_blocks" {
  description = "Private CIDR blocks (e.g. EKS pod/node subnets) permitted to connect to RDS TCP port 5432."
  type        = list(string)
  default     = []
}

variable "allowed_security_group_ids" {
  description = "Security Group IDs (e.g. EKS node/pod security groups) permitted to connect to RDS TCP port 5432."
  type        = list(string)
  default     = []
}

variable "postgres_engine_version" {
  description = "RDS PostgreSQL 17 engine version (e.g. '17' or '17.4')."
  type        = string
  default     = "17"

  validation {
    condition     = startswith(var.postgres_engine_version, "17")
    error_message = "postgres_engine_version must target PostgreSQL 17 (e.g. '17' or '17.4')."
  }
}

variable "db_instance_class" {
  description = "RDS instance class for the PostgreSQL catalog."
  type        = string
  default     = "db.t4g.medium"
}

variable "db_allocated_storage" {
  description = "Initial allocated storage in GiB for RDS PostgreSQL."
  type        = number
  default     = 50
}

variable "db_max_allocated_storage" {
  description = "Maximum storage autoscaling ceiling in GiB for RDS PostgreSQL (0 disables autoscaling)."
  type        = number
  default     = 200
}

variable "db_storage_type" {
  description = "RDS EBS storage type."
  type        = string
  default     = "gp3"
}

variable "db_name" {
  description = "Initial PostgreSQL database name created on the RDS instance."
  type        = string
  default     = "trk"

  validation {
    condition     = can(regex("^[a-zA-Z_][a-zA-Z0-9_]{0,62}$", var.db_name))
    error_message = "db_name must be a valid PostgreSQL identifier."
  }
}

variable "db_username" {
  description = "Master PostgreSQL username for the RDS instance."
  type        = string
  default     = "trk"

  validation {
    condition     = can(regex("^[a-zA-Z_][a-zA-Z0-9_]{0,62}$", var.db_username))
    error_message = "db_username must be a valid PostgreSQL identifier."
  }
}

variable "db_password" {
  description = "Master PostgreSQL password. When null, a 32-character random password is generated."
  type        = string
  default     = null
  sensitive   = true
}

variable "rds_kms_key_arn" {
  description = "Optional customer-managed KMS key ARN for RDS storage and Performance Insights encryption. Uses AWS-managed KMS key when null."
  type        = string
  default     = null
}

variable "multi_az" {
  description = "Enable Multi-AZ standby deployment for RDS high availability."
  type        = bool
  default     = true
}

variable "backup_retention_period" {
  description = "Automated RDS backup retention window in days (enables PostgreSQL PITR; default 14 days)."
  type        = number
  default     = 14

  validation {
    condition     = var.backup_retention_period >= 1 && var.backup_retention_period <= 35
    error_message = "backup_retention_period must be between 1 and 35 days to keep Point-in-Time Recovery (PITR) enabled."
  }
}

variable "backup_window" {
  description = "Preferred daily UTC backup window (HH24:MI-HH24:MI) for RDS automated snapshots."
  type        = string
  default     = "03:00-04:00"
}

variable "maintenance_window" {
  description = "Preferred weekly UTC maintenance window (ddd:HH24:MI-ddd:HH24:MI) for RDS."
  type        = string
  default     = "sun:04:30-sun:05:30"
}

variable "deletion_protection" {
  description = "Protect the RDS instance against accidental deletion."
  type        = bool
  default     = true
}

variable "skip_final_snapshot" {
  description = "Skip creating a final DB snapshot when destroying RDS (keep false in production)."
  type        = bool
  default     = false
}

variable "apply_immediately" {
  description = "Apply RDS modifications immediately rather than waiting for the next maintenance window."
  type        = bool
  default     = false
}

variable "performance_insights_enabled" {
  description = "Enable RDS Performance Insights on the PostgreSQL catalog."
  type        = bool
  default     = true
}

variable "postgres_ssl_mode" {
  description = "PostgreSQL sslmode query parameter appended to TRK_DATABASE_URL. Defaults to 'require' (TLS enforced by rds.force_ssl = 1); set to 'verify-full' when mounting the AWS RDS CA bundle into pods."
  type        = string
  default     = "require"

  validation {
    condition     = contains(["require", "verify-ca", "verify-full"], var.postgres_ssl_mode)
    error_message = "postgres_ssl_mode must be one of: require, verify-ca, verify-full."
  }
}

variable "database_schema" {
  description = "Optional PostgreSQL schema name for experiment-tracker tables (empty uses default search_path)."
  type        = string
  default     = ""
}

# ------------------------------------------------------------------------------
# S3 Object Storage & Optional Cross-Region Replication (CRR)
# ------------------------------------------------------------------------------

variable "s3_bucket_name" {
  description = "Explicit S3 bucket name for immutable Parquet segments and blobs. Defaults to '<name_prefix>-objects' when null."
  type        = string
  default     = null
}

variable "s3_object_prefix" {
  description = "Optional S3 key prefix (without leading slash, e.g. 'prod/') used to scope least-privilege IRSA object permissions. Leave empty until Wave 3 TRK_S3_PREFIX runtime support is enabled, as current trk-store probes 'trk-probe' at bucket root."
  type        = string
  default     = ""
}

variable "s3_kms_key_arn" {
  description = "Optional customer-managed KMS key ARN for S3 SSE-KMS encryption (with Bucket Keys enabled). Uses SSE-S3 (AES256) when null."
  type        = string
  default     = null
}

variable "s3_force_destroy" {
  description = "Allow destroying the S3 bucket even when it contains versioned objects (keep false in production)."
  type        = bool
  default     = false
}

variable "abort_incomplete_multipart_days" {
  description = "Days after initiation before incomplete S3 multipart uploads are automatically aborted."
  type        = number
  default     = 7

  validation {
    condition     = var.abort_incomplete_multipart_days >= 1
    error_message = "abort_incomplete_multipart_days must be >= 1."
  }
}

variable "noncurrent_version_expiration_days" {
  description = "Days to retain noncurrent object versions before permanent expiration (align with RDS PITR window)."
  type        = number
  default     = 30

  validation {
    condition     = var.noncurrent_version_expiration_days >= 1
    error_message = "noncurrent_version_expiration_days must be >= 1."
  }
}

variable "transition_to_ia_days" {
  description = "Optional days after creation before transitioning current objects to STANDARD_IA (must be >= 30 when set)."
  type        = number
  default     = null

  validation {
    condition     = var.transition_to_ia_days == null ? true : var.transition_to_ia_days >= 30
    error_message = "transition_to_ia_days must be null or >= 30 (AWS S3 minimum duration for STANDARD_IA)."
  }
}

variable "crr_destination_bucket_arn" {
  description = "Optional destination S3 bucket ARN (with versioning enabled) to configure automatic Cross-Region Replication (CRR)."
  type        = string
  default     = null
}

variable "crr_destination_kms_key_arn" {
  description = "Optional destination region KMS key ARN used to encrypt replicated objects when CRR is enabled."
  type        = string
  default     = null
}

variable "crr_destination_storage_class" {
  description = "Storage class for replicated objects in the CRR destination bucket."
  type        = string
  default     = "STANDARD"
}

# ------------------------------------------------------------------------------
# Least-Privilege EKS IRSA Role
# ------------------------------------------------------------------------------

variable "enable_irsa" {
  description = "Create a least-privilege IAM Role for Service Accounts (IRSA) scoped to the S3 bucket."
  type        = bool
  default     = true
}

variable "eks_oidc_provider_arn" {
  description = "EKS cluster IAM OIDC provider ARN (required when enable_irsa = true)."
  type        = string
  default     = null
}

variable "eks_oidc_issuer_url" {
  description = "EKS cluster OIDC issuer URL (with or without https://; required when enable_irsa = true)."
  type        = string
  default     = null
}

variable "kubernetes_namespace" {
  description = "Kubernetes namespace running experiment-tracker pods (bound in IRSA OIDC subject claim)."
  type        = string
  default     = "experiments"
}

variable "kubernetes_service_account_name" {
  description = "Kubernetes ServiceAccount name bound in the IRSA OIDC subject claim."
  type        = string
  default     = "experiment-tracker"
}

# ------------------------------------------------------------------------------
# AWS Secrets Manager & Bearer Token
# ------------------------------------------------------------------------------

variable "create_secrets_manager_secret" {
  description = "Store TRK_DATABASE_URL, TRK_TOKEN, and S3 coordinates in AWS Secrets Manager."
  type        = bool
  default     = true
}

variable "secrets_manager_kms_key_id" {
  description = "Optional KMS key ID or ARN used to encrypt the AWS Secrets Manager secret."
  type        = string
  default     = null
}

variable "secrets_manager_recovery_window_in_days" {
  description = "Recovery window in days before a deleted Secrets Manager secret is permanently purged (0 forces immediate deletion)."
  type        = number
  default     = 30
}

variable "generate_trk_token" {
  description = "Automatically generate a 48-character random TRK_TOKEN when trk_token is null. Set false when passing a computed token from another module."
  type        = bool
  default     = true
}

variable "trk_token" {
  description = "Bearer token (TRK_TOKEN) for experiment-tracker API clients. Generated automatically (48 chars) when null and generate_trk_token = true."
  type        = string
  default     = null
  sensitive   = true

  validation {
    condition     = var.trk_token == null ? true : length(var.trk_token) >= 16
    error_message = "trk_token must be at least 16 characters when explicitly supplied."
  }
}
