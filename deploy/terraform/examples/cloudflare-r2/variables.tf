variable "cloudflare_account_id" {
  description = "32-character hexadecimal Cloudflare Account ID."
  type        = string
}

variable "r2_bucket_name" {
  description = "Cloudflare R2 bucket name for experiment-tracker segments and blobs."
  type        = string
  default     = "trk-prod-objects"
}

variable "r2_location" {
  description = "Cloudflare R2 location hint ('apac', 'eeur', 'enam', 'weur', 'wnam', 'oc')."
  type        = string
  default     = "enam"
}

variable "r2_jurisdiction" {
  description = "Cloudflare R2 jurisdiction ('default', 'eu', or 'fedramp'; 'us' awaits upstream cloudflare/cloudflare lifecycle and CORS schema support)."
  type        = string
  default     = "default"

  validation {
    condition     = contains(["default", "eu", "fedramp"], var.r2_jurisdiction)
    error_message = "r2_jurisdiction must be one of: default, eu, fedramp."
  }
}

variable "r2_access_key_id" {
  description = "Bucket-scoped Cloudflare R2 S3 Access Key ID (supply via TF_VAR_r2_access_key_id)."
  type        = string
  sensitive   = true
}

variable "r2_secret_access_key" {
  description = "Bucket-scoped Cloudflare R2 S3 Secret Access Key (supply via TF_VAR_r2_secret_access_key)."
  type        = string
  sensitive   = true
}

variable "database_url" {
  description = "External PostgreSQL 17 connection URL with TLS (supply via TF_VAR_database_url)."
  type        = string
  sensitive   = true
}

variable "database_schema" {
  description = "Optional PostgreSQL schema name."
  type        = string
  default     = ""
}

variable "trk_token" {
  description = "Optional explicit TRK_TOKEN bearer secret (generated automatically when null)."
  type        = string
  default     = null
  sensitive   = true
}

variable "kubeconfig_path" {
  description = "Path to kubeconfig file."
  type        = string
  default     = "~/.kube/config"
}

variable "kube_context" {
  description = "Optional kubeconfig context name."
  type        = string
  default     = null
}

variable "namespace" {
  description = "Kubernetes namespace for experiment-tracker."
  type        = string
  default     = "experiments"
}

variable "image_repository" {
  description = "Container image repository for experiment-tracker."
  type        = string
  default     = "experiment-tracker"
}

variable "image_tag" {
  description = "Container image tag (empty uses chart appVersion)."
  type        = string
  default     = ""
}

variable "replica_count" {
  description = "Number of StatefulSet server replicas in cluster mode."
  type        = number
  default     = 3
}

variable "router_replicas" {
  description = "Number of stateless HAProxy router replicas."
  type        = number
  default     = 2
}
