variable "release_name" {
  description = "Helm release name (controls StatefulSet, Router Deployment, and Service names)."
  type        = string
  default     = "tracker"
}

variable "namespace" {
  description = "Target Kubernetes namespace for the experiment-tracker Helm release."
  type        = string
  default     = "experiments"
}

variable "create_namespace" {
  description = "Have Helm create the target namespace if it does not already exist."
  type        = bool
  default     = true
}

variable "chart_path" {
  description = "Local filesystem path to charts/experiment-tracker (used when chart_repository is null)."
  type        = string
  default     = null
}

variable "chart_repository" {
  description = "Optional HTTPS or OCI Helm chart repository URL for published chart releases."
  type        = string
  default     = null
}

variable "chart_name" {
  description = "Chart name within chart_repository (ignored when deploying from local chart_path)."
  type        = string
  default     = "experiment-tracker"
}

variable "chart_version" {
  description = "Optional semantic chart version constraint when installing from chart_repository."
  type        = string
  default     = null
}

variable "atomic" {
  description = "Roll back automatically on failed install/upgrade."
  type        = bool
  default     = true
}

variable "cleanup_on_fail" {
  description = "Delete newly created resources when an upgrade fails."
  type        = bool
  default     = true
}

variable "wait" {
  description = "Wait until all Pods, PVCs, Services, and StatefulSets report ready."
  type        = bool
  default     = true
}

variable "timeout_seconds" {
  description = "Maximum time in seconds to wait for Helm install/upgrade completion."
  type        = number
  default     = 300
}

# ------------------------------------------------------------------------------
# Typed Chart Values (charts/experiment-tracker/values.yaml)
# ------------------------------------------------------------------------------

variable "mode" {
  description = "Storage mode ('file', 'sqlite', 'local', or 'cluster')."
  type        = string
  default     = "cluster"

  validation {
    condition     = contains(["file", "sqlite", "local", "cluster"], var.mode)
    error_message = "mode must be one of: file, sqlite, local, cluster."
  }
}

variable "replica_count" {
  description = "Number of tracker StatefulSet server replicas (must be 1 for file/sqlite/local; >= 1 for cluster)."
  type        = number
  default     = 3

  validation {
    condition     = var.replica_count >= 1 && floor(var.replica_count) == var.replica_count
    error_message = "replica_count must be an integer >= 1."
  }
}

variable "image_repository" {
  description = "Container image repository for experiment-tracker server pods."
  type        = string
  default     = "experiment-tracker"
}

variable "image_tag" {
  description = "Container image tag (empty string defaults to the chart's appVersion)."
  type        = string
  default     = ""
}

variable "image_pull_policy" {
  description = "Kubernetes imagePullPolicy ('Always', 'IfNotPresent', 'Never')."
  type        = string
  default     = "IfNotPresent"

  validation {
    condition     = contains(["Always", "IfNotPresent", "Never"], var.image_pull_policy)
    error_message = "image_pull_policy must be 'Always', 'IfNotPresent', or 'Never'."
  }
}

variable "image_pull_secrets" {
  description = "Optional list of imagePullSecrets names for private container registries."
  type        = list(string)
  default     = []
}

variable "existing_secret" {
  description = "Name of the Kubernetes Secret containing TRK_TOKEN (and TRK_DATABASE_URL / TRK_S3_* keys)."
  type        = string
  default     = "trk-credentials"

  validation {
    condition     = length(trimspace(var.existing_secret)) > 0
    error_message = "existing_secret must be a non-empty Kubernetes Secret name."
  }
}

variable "database_schema" {
  description = "Optional PostgreSQL schema name (TRK_DATABASE_SCHEMA)."
  type        = string
  default     = ""
}

variable "persistence_storage_class" {
  description = "Kubernetes StorageClass for single-writer modes (empty uses cluster default StorageClass)."
  type        = string
  default     = ""
}

variable "persistence_size" {
  description = "PersistentVolumeClaim size for single-writer modes (e.g. '50Gi')."
  type        = string
  default     = "10Gi"
}

variable "live_ring_mib" {
  description = "Per-replica live ring buffer memory budget in MiB (TRK_LIVE_RING_MIB)."
  type        = number
  default     = 128
}

variable "cache_mib" {
  description = "Per-replica segment read cache memory budget in MiB (TRK_CACHE_MIB)."
  type        = number
  default     = 64
}

variable "backends" {
  description = "Optional DAL backend overrides matching charts/experiment-tracker values.yaml (`catalog`, `blobs`, `nvmeCacheMiB`)."
  type = object({
    catalog        = optional(string, "")
    blobs          = optional(string, "")
    nvme_cache_mib = optional(number, 0)
  })
  default = {}

  validation {
    condition = (
      contains(["", "file", "sqlite", "postgres"], var.backends.catalog) &&
      contains(["", "local", "s3", "gcs", "azure"], var.backends.blobs) &&
      var.backends.nvme_cache_mib >= 0 &&
      floor(var.backends.nvme_cache_mib) == var.backends.nvme_cache_mib
    )
    error_message = "backends.catalog must be in ['', 'file', 'sqlite', 'postgres'], backends.blobs in ['', 'local', 's3', 'gcs', 'azure'], and backends.nvme_cache_mib an integer >= 0."
  }
}

variable "resources" {
  description = "Kubernetes CPU/memory resource requests and limits for tracker server pods."
  type = object({
    requests = optional(object({
      cpu    = optional(string, "250m")
      memory = optional(string, "512Mi")
    }), {})
    limits = optional(object({
      cpu    = optional(string)
      memory = optional(string, "2Gi")
    }), {})
  })
  default = {}
}

variable "router_image" {
  description = "HAProxy container image for cluster-mode consistent-hash routers."
  type        = string
  default     = "haproxy:3.2-alpine"
}

variable "router_replicas" {
  description = "Number of stateless HAProxy router replicas in cluster mode."
  type        = number
  default     = 2

  validation {
    condition     = var.router_replicas >= 1 && floor(var.router_replicas) == var.router_replicas
    error_message = "router_replicas must be an integer >= 1."
  }
}

variable "router_cluster_domain" {
  description = "Kubernetes cluster DNS domain used by HAProxy to resolve headless peer pod FQDNs."
  type        = string
  default     = "cluster.local"
}

variable "router_resources" {
  description = "Kubernetes CPU/memory resource requests and limits for HAProxy router pods."
  type = object({
    requests = optional(object({
      cpu    = optional(string, "50m")
      memory = optional(string, "64Mi")
    }), {})
    limits = optional(object({
      cpu    = optional(string)
      memory = optional(string, "256Mi")
    }), {})
  })
  default = {}
}

variable "extra_values" {
  description = "Additional YAML documents merged in order after base typed values (e.g. Wave 2 serviceAccount, s3, tls.caBundle, ingress, gateway, networkPolicy, serviceMonitor, backup)."
  type        = list(string)
  default     = []
}

variable "sensitive_set" {
  description = "Optional map of sensitive chart dot-paths to values, passed strictly via set_sensitive blocks so secrets never leak in plan output."
  type        = map(string)
  default     = {}
  sensitive   = true
}
