variable "rustfs_endpoint" {
  description = "HTTPS (or in-cluster HTTP when allow_http = true) URL of your self-hosted RustFS S3 endpoint."
  type        = string
  default     = "https://rustfs.storage.svc.cluster.local:9000"

  validation {
    condition     = can(regex("^https?://[^/]+", var.rustfs_endpoint))
    error_message = "rustfs_endpoint must be a valid http:// or https:// URL."
  }
}

variable "rustfs_bucket" {
  description = "RustFS bucket name for experiment-tracker segments and blobs."
  type        = string
  default     = "trk"
}

variable "rustfs_region" {
  description = "RustFS S3 signing region."
  type        = string
  default     = "us-east-1"
}

variable "rustfs_access_key" {
  description = "RustFS S3 Access Key (supply via TF_VAR_rustfs_access_key)."
  type        = string
  sensitive   = true
}

variable "rustfs_secret_key" {
  description = "RustFS S3 Secret Key (supply via TF_VAR_rustfs_secret_key)."
  type        = string
  sensitive   = true
}

variable "allow_http" {
  description = "Permit plaintext http:// RustFS endpoints (isolated in-cluster lab setups only; keep false in production)."
  type        = bool
  default     = false
}

variable "create_bucket" {
  description = "Allow experiment-tracker to create the RustFS bucket on first startup (false in production, true for fresh lab installs)."
  type        = bool
  default     = false
}

variable "ca_bundle_pem" {
  description = "Optional PEM-encoded internal CA certificate bundle for verifying RustFS and PostgreSQL TLS."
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
  description = "Enable Kubernetes NetworkPolicies scoping ingress and egress (including TCP 443 and 9000 for RustFS)."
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
