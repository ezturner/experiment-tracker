variable "project_id" {
  description = "GCP Project ID where Cloud SQL, GCS, IAM, and Secret Manager resources are created."
  type        = string
}

variable "region" {
  description = "GCP region for Cloud SQL and default GCS bucket placement (e.g. 'us-central1')."
  type        = string
  default     = "us-central1"
}

variable "name_prefix" {
  description = "Resource name prefix (lowercase alphanumeric and hyphens, e.g. 'trk-prod')."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,24}[a-z0-9]$", var.name_prefix))
    error_message = "name_prefix must be 3-26 lowercase alphanumeric characters or hyphens, starting with a letter."
  }
}

variable "labels" {
  description = "Common GCP labels applied to supported resources."
  type        = map(string)
  default     = {}
}

# ------------------------------------------------------------------------------
# Cloud SQL PostgreSQL 17
# ------------------------------------------------------------------------------

variable "postgres_version" {
  description = "Cloud SQL PostgreSQL 17 engine version."
  type        = string
  default     = "POSTGRES_17"

  validation {
    condition     = startswith(var.postgres_version, "POSTGRES_17")
    error_message = "postgres_version must target PostgreSQL 17 ('POSTGRES_17')."
  }
}

variable "db_edition" {
  description = "Cloud SQL edition ('ENTERPRISE' or 'ENTERPRISE_PLUS')."
  type        = string
  default     = "ENTERPRISE"

  validation {
    condition     = contains(["ENTERPRISE", "ENTERPRISE_PLUS"], var.db_edition)
    error_message = "db_edition must be 'ENTERPRISE' or 'ENTERPRISE_PLUS'."
  }
}

variable "db_tier" {
  description = "Cloud SQL machine tier (e.g. 'db-custom-2-8192')."
  type        = string
  default     = "db-custom-2-8192"
}

variable "availability_type" {
  description = "Cloud SQL availability topology: 'REGIONAL' (HA standby) or 'ZONAL' (single zone)."
  type        = string
  default     = "REGIONAL"

  validation {
    condition     = contains(["REGIONAL", "ZONAL"], var.availability_type)
    error_message = "availability_type must be 'REGIONAL' or 'ZONAL'."
  }
}

variable "disk_size_gb" {
  description = "Initial SSD disk size in GB for Cloud SQL PostgreSQL."
  type        = number
  default     = 50
}

variable "disk_autoresize" {
  description = "Automatically expand Cloud SQL SSD storage as utilization grows."
  type        = bool
  default     = true
}

variable "ipv4_enabled" {
  description = "Assign a public IPv4 address to Cloud SQL (keep false in production when using Private IP)."
  type        = bool
  default     = false
}

variable "private_network" {
  description = "VPC network self_link or ID (projects/<project>/global/networks/<vpc>) with Private Services Access peering for Cloud SQL."
  type        = string
  default     = null
}

variable "allocated_ip_range" {
  description = "Optional named Private Services Access IP range for Cloud SQL Private IP placement."
  type        = string
  default     = null
}

variable "backup_start_time" {
  description = "Daily UTC start time (HH:MM) for automated Cloud SQL backups."
  type        = string
  default     = "03:00"
}

variable "retained_backups" {
  description = "Number of automated Cloud SQL daily backups to retain."
  type        = number
  default     = 14

  validation {
    condition     = var.retained_backups >= 1 && var.retained_backups <= 365
    error_message = "retained_backups must be between 1 and 365."
  }
}

variable "transaction_log_retention_days" {
  description = "Number of days of PostgreSQL WAL transaction logs retained for Point-in-Time Recovery (1-7)."
  type        = number
  default     = 7

  validation {
    condition     = var.transaction_log_retention_days >= 1 && var.transaction_log_retention_days <= 7
    error_message = "transaction_log_retention_days must be between 1 and 7."
  }
}

variable "deletion_protection" {
  description = "Protect the Cloud SQL PostgreSQL instance against accidental Terraform/API deletion."
  type        = bool
  default     = true
}

variable "cloudsql_kms_key_name" {
  description = "Optional Cloud KMS cryptoKey resource ID for Customer-Managed Encryption Keys (CMEK) on Cloud SQL."
  type        = string
  default     = null
}

variable "db_name" {
  description = "PostgreSQL database name created on the Cloud SQL instance."
  type        = string
  default     = "trk"
}

variable "db_username" {
  description = "PostgreSQL username created on the Cloud SQL instance."
  type        = string
  default     = "trk"
}

variable "db_password" {
  description = "PostgreSQL user password. When null, a 32-character random password is generated."
  type        = string
  default     = null
  sensitive   = true
}

variable "postgres_ssl_mode" {
  description = "PostgreSQL sslmode query parameter appended to TRK_DATABASE_URL (Cloud SQL enforces ENCRYPTED_ONLY on the server side)."
  type        = string
  default     = "require"

  validation {
    condition     = contains(["require", "verify-ca", "verify-full"], var.postgres_ssl_mode)
    error_message = "postgres_ssl_mode must be one of: require, verify-ca, verify-full."
  }
}

variable "database_schema" {
  description = "Optional PostgreSQL schema name for experiment-tracker tables."
  type        = string
  default     = ""
}

# ------------------------------------------------------------------------------
# Google Cloud Storage (GCS) Bucket
# ------------------------------------------------------------------------------

variable "gcs_bucket_name" {
  description = "Explicit GCS bucket name. Defaults to '<project_id>-<name_prefix>-objects' when null."
  type        = string
  default     = null
}

variable "gcs_location" {
  description = "GCS bucket location (region, dual-region, or multi-region). Defaults to var.region when null."
  type        = string
  default     = null
}

variable "gcs_storage_class" {
  description = "Default GCS storage class ('STANDARD', 'NEARLINE', 'COLDLINE', 'ARCHIVE')."
  type        = string
  default     = "STANDARD"
}

variable "gcs_kms_key_name" {
  description = "Optional Cloud KMS cryptoKey resource ID for GCS default CMEK object encryption."
  type        = string
  default     = null
}

variable "gcs_force_destroy" {
  description = "Allow destroying the GCS bucket when it still holds objects/versions (keep false in production)."
  type        = bool
  default     = false
}

variable "abort_incomplete_multipart_days" {
  description = "Days after initiation before incomplete multipart uploads are aborted."
  type        = number
  default     = 7

  validation {
    condition     = var.abort_incomplete_multipart_days >= 1
    error_message = "abort_incomplete_multipart_days must be >= 1."
  }
}

variable "noncurrent_version_expiration_days" {
  description = "Days since becoming noncurrent before archived object versions are permanently deleted."
  type        = number
  default     = 30

  validation {
    condition     = var.noncurrent_version_expiration_days >= 1
    error_message = "noncurrent_version_expiration_days must be >= 1."
  }
}

# ------------------------------------------------------------------------------
# Dedicated Service Account, Workload Identity & S3-Interop HMAC
# ------------------------------------------------------------------------------

variable "service_account_id" {
  description = "GCP Service Account ID (6-30 chars). Defaults to '<name_prefix>-trk' when null."
  type        = string
  default     = null
}

variable "enable_workload_identity" {
  description = "Bind roles/iam.workloadIdentityUser from GKE (<project_id>.svc.id.goog[<namespace>/<sa>]) to the dedicated GCP Service Account."
  type        = bool
  default     = true
}

variable "kubernetes_namespace" {
  description = "Kubernetes namespace running experiment-tracker pods."
  type        = string
  default     = "experiments"
}

variable "kubernetes_service_account_name" {
  description = "Kubernetes ServiceAccount name annotated for GKE Workload Identity."
  type        = string
  default     = "experiment-tracker"
}

variable "create_hmac_key" {
  description = "Provision a scoped GCS S3-interoperability HMAC key for https://storage.googleapis.com."
  type        = bool
  default     = true
}

# ------------------------------------------------------------------------------
# Secret Manager & Bearer Token
# ------------------------------------------------------------------------------

variable "create_secret_manager_secrets" {
  description = "Store TRK_DATABASE_URL, TRK_TOKEN, and optional GCS HMAC credentials in Google Secret Manager."
  type        = bool
  default     = true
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
