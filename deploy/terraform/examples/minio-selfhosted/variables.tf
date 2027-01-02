variable "minio_endpoint" {
  description = "HTTPS URL of your self-hosted MinIO S3 API endpoint."
  type        = string
  default     = "https://minio.storage.svc.cluster.local:9000"

  validation {
    condition     = can(regex("^https?://[^/]+", var.minio_endpoint))
    error_message = "minio_endpoint must be a valid http:// or https:// URL."
  }
}

variable "minio_bucket" {
  description = "Pre-created MinIO bucket name for experiment-tracker segments and blobs."
  type        = string
  default     = "trk-objects"
}

variable "minio_region" {
  description = "MinIO region configured via MINIO_REGION_NAME (defaults to 'us-east-1')."
  type        = string
  default     = "us-east-1"
}

variable "minio_access_key" {
  description = "Scoped MinIO service account Access Key (supply via TF_VAR_minio_access_key)."
  type        = string
  sensitive   = true
}

variable "minio_secret_key" {
  description = "Scoped MinIO service account Secret Key (supply via TF_VAR_minio_secret_key)."
  type        = string
  sensitive   = true
}

variable "allow_http" {
  description = "Permit plaintext http:// MinIO endpoints (isolated lab clusters only; keep false in production)."
  type        = bool
  default     = false
}

variable "ca_bundle_pem" {
  description = "Optional PEM-encoded internal Root/Intermediate CA certificate bundle used to verify MinIO and PostgreSQL TLS."
  type        = string
  default     = ""
}

variable "database_url" {
  description = "PostgreSQL 17 connection URL (supply via TF_VAR_database_url)."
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

variable "enable_metrics" {
  description = "Enable internal Prometheus metrics listeners on server and HAProxy router pods."
  type        = bool
  default     = false
}

variable "enable_service_monitor" {
  description = "Create Prometheus Operator ServiceMonitor CRDs (requires enable_metrics = true)."
  type        = bool
  default     = false
}

variable "enable_network_policy" {
  description = "Enable Kubernetes NetworkPolicies scoping ingress and egress (including TCP 443 and 9000 for MinIO)."
  type        = bool
  default     = false
}

variable "backup" {
  description = "Optional scheduled point-in-time backup CronJob configuration."
  type = object({
    enabled          = optional(bool, false)
    schedule         = optional(string, "0 3 * * *")
    command          = optional(list(string), [])
    args             = optional(list(string), [])
    image_repository = optional(string, "")
    image_tag        = optional(string, "")
    existing_claim   = optional(string, "")
  })
  default = {}

  validation {
    condition     = var.backup.enabled ? (trimspace(var.backup.schedule) != "" && length(var.backup.command) > 0) : true
    error_message = "backup.enabled = true requires a non-empty schedule and non-empty command list."
  }
}
