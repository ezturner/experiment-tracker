variable "b2_endpoint" {
  description = "Backblaze B2 S3-compatible endpoint URL for your bucket's cluster (e.g. 'https://s3.us-west-004.backblazeb2.com')."
  type        = string
  default     = "https://s3.us-west-004.backblazeb2.com"
}

variable "b2_bucket" {
  description = "Pre-created private Backblaze B2 bucket name."
  type        = string
}

variable "b2_region" {
  description = "Optional explicit Backblaze B2 region (when null, extracted automatically from b2_endpoint, e.g. 'us-west-004')."
  type        = string
  default     = null
}

variable "b2_key_id" {
  description = "Bucket-scoped Backblaze B2 Application Key ID (supply via TF_VAR_b2_key_id)."
  type        = string
  sensitive   = true
}

variable "b2_application_key" {
  description = "Bucket-scoped Backblaze B2 Application Key secret (supply via TF_VAR_b2_application_key)."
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
  description = "Enable Kubernetes NetworkPolicies scoping ingress and egress traffic."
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
