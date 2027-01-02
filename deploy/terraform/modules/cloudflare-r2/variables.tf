variable "account_id" {
  description = "Cloudflare Account ID (32-character hex identifier) that owns the R2 bucket."
  type        = string

  validation {
    condition     = can(regex("^[a-fA-F0-9]{32}$", var.account_id))
    error_message = "account_id must be a 32-character hexadecimal Cloudflare Account ID."
  }
}

variable "bucket_name" {
  description = "Name of the Cloudflare R2 bucket (3-63 lowercase letters, numbers, and hyphens)."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$", var.bucket_name))
    error_message = "bucket_name must be 3-63 lowercase alphanumeric characters or hyphens."
  }
}

variable "location" {
  description = "Optional Cloudflare R2 placement location hint ('apac', 'eeur', 'enam', 'weur', 'wnam', 'oc')."
  type        = string
  default     = "enam"

  validation {
    condition     = var.location == null || contains(["apac", "eeur", "enam", "weur", "wnam", "oc"], var.location)
    error_message = "location must be null or one of: apac, eeur, enam, weur, wnam, oc."
  }
}

variable "jurisdiction" {
  description = "Cloudflare R2 data residency jurisdiction ('default', 'eu', 'fedramp', 'us')."
  type        = string
  default     = "default"

  validation {
    condition     = contains(["default", "eu", "fedramp", "us"], var.jurisdiction)
    error_message = "jurisdiction must be one of: default, eu, fedramp, us."
  }
}

variable "storage_class" {
  description = "Default Cloudflare R2 storage class for newly uploaded objects ('Standard' or 'InfrequentAccess')."
  type        = string
  default     = "Standard"

  validation {
    condition     = contains(["Standard", "InfrequentAccess"], var.storage_class)
    error_message = "storage_class must be 'Standard' or 'InfrequentAccess'."
  }
}

variable "force_destroy" {
  description = "Allow Terraform/OpenTofu to empty and delete a non-empty R2 bucket on destroy (keep false in production)."
  type        = bool
  default     = false
}

variable "abort_incomplete_multipart_days" {
  description = "Days after initiation before incomplete multipart uploads are aborted via R2 bucket lifecycle rules."
  type        = number
  default     = 7

  validation {
    condition     = var.abort_incomplete_multipart_days >= 1
    error_message = "abort_incomplete_multipart_days must be >= 1."
  }
}

variable "cors_rules" {
  description = "Optional CORS rules configured on the R2 bucket."
  type = list(object({
    id              = optional(string)
    allowed_origins = list(string)
    allowed_methods = list(string)
    allowed_headers = optional(list(string))
    expose_headers  = optional(list(string))
    max_age_seconds = optional(number)
  }))
  default = []
}

variable "database_url" {
  description = "External PostgreSQL 17 connection URL (e.g. 'postgresql://...?sslmode=verify-full') paired with R2 in cluster mode."
  type        = string
  sensitive   = true
}

variable "database_schema" {
  description = "Optional PostgreSQL schema name for experiment-tracker tables."
  type        = string
  default     = ""
}

variable "r2_access_key_id" {
  description = "Bucket-scoped Cloudflare R2 S3 API Access Key ID (Object Read & Write permission on this bucket only)."
  type        = string
  sensitive   = true
}

variable "r2_secret_access_key" {
  description = "Bucket-scoped Cloudflare R2 S3 API Secret Access Key."
  type        = string
  sensitive   = true
}

variable "trk_token" {
  description = "Bearer token (TRK_TOKEN) for experiment-tracker API clients. Generated automatically (48 chars) when null."
  type        = string
  default     = null
  sensitive   = true

  validation {
    condition     = var.trk_token == null || length(var.trk_token) >= 16
    error_message = "trk_token must be at least 16 characters when explicitly supplied."
  }
}
