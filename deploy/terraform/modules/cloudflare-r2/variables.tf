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
    condition     = var.location == null ? true : contains(["apac", "eeur", "enam", "weur", "wnam", "oc"], var.location)
    error_message = "location must be null or one of: apac, eeur, enam, weur, wnam, oc."
  }
}

variable "jurisdiction" {
  description = "Cloudflare R2 data residency jurisdiction ('default', 'eu', or 'fedramp'; 'us' awaits upstream cloudflare/cloudflare lifecycle and CORS schema support)."
  type        = string
  default     = "default"

  validation {
    condition     = contains(["default", "eu", "fedramp"], var.jurisdiction)
    error_message = "jurisdiction must be one of: default, eu, fedramp."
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

variable "database_schema" {
  description = "Optional PostgreSQL schema name included in the rendered helm_values map."
  type        = string
  default     = ""
}
