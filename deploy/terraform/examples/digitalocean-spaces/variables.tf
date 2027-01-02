variable "do_region" {
  description = "DigitalOcean Spaces region slug (e.g. 'nyc3', 'sfo3', 'ams3', 'fra1', 'sgp1', 'lon1', 'tor1', 'syd1', 'blr1', 'atl1')."
  type        = string
  default     = "nyc3"

  validation {
    condition     = can(regex("^[a-z0-9-]+$", var.do_region))
    error_message = "do_region must be a lowercase alphanumeric DigitalOcean region slug (e.g. 'nyc3')."
  }
}

variable "spaces_endpoint" {
  description = "Optional explicit DigitalOcean Spaces S3 endpoint URL. Defaults to 'https://<do_region>.digitaloceanspaces.com' when null."
  type        = string
  default     = null
}

variable "spaces_bucket" {
  description = "Pre-created private DigitalOcean Spaces bucket name."
  type        = string
  default     = "trk-prod-objects"
}

variable "spaces_access_key" {
  description = "Bucket-scoped DigitalOcean Spaces Access Key ID (supply via TF_VAR_spaces_access_key)."
  type        = string
  sensitive   = true
}

variable "spaces_secret_key" {
  description = "Bucket-scoped DigitalOcean Spaces Secret Key (supply via TF_VAR_spaces_secret_key)."
  type        = string
  sensitive   = true
}

variable "database_url" {
  description = "DigitalOcean Managed PostgreSQL 17 (or external PostgreSQL 17) TLS connection URL (supply via TF_VAR_database_url)."
  type        = string
  sensitive   = true

  validation {
    condition = (
      can(regex("^postgres(?:ql)?://", var.database_url)) &&
      length(regexall("[?&](?:sslmode|ssl-mode|ssl)=", lower(var.database_url))) == 1 &&
      can(regex("[?&]sslmode=(?:require|verify-ca|verify-full)(?:&|$)", lower(var.database_url)))
    )
    error_message = "database_url must be a PostgreSQL URL with a single TLS parameter enforcing sslmode=require, sslmode=verify-ca, or sslmode=verify-full (conflicting ssl/ssl-mode/sslmode parameters and disable/allow/prefer are forbidden)."
  }
}

variable "database_schema" {
  description = "Optional PostgreSQL schema name."
  type        = string
  default     = ""
}

variable "database_egress_port" {
  description = "PostgreSQL TCP port permitted by NetworkPolicy egress (DigitalOcean Managed PostgreSQL uses 25060 by default; use 5432 for standard PostgreSQL)."
  type        = number
  default     = 25060
}

variable "ca_bundle_pem" {
  description = "Optional DigitalOcean Managed Database CA certificate PEM mounted at /etc/trk/certs/ca.crt so ?sslmode=verify-full validates database TLS."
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
  description = "Path to kubeconfig file targeting the DOKS (or external Kubernetes) cluster."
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
