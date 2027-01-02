variable "project_id" {
  description = "GCP Project ID."
  type        = string
}

variable "region" {
  description = "GCP region for Cloud SQL PostgreSQL 17 and GCS."
  type        = string
  default     = "us-central1"
}

variable "name_prefix" {
  description = "Resource name prefix."
  type        = string
  default     = "trk-prod"
}

variable "private_network" {
  description = "VPC network self_link or ID peered via Private Services Access for Cloud SQL Private IP."
  type        = string
}

variable "availability_type" {
  description = "Cloud SQL availability topology ('REGIONAL' for HA or 'ZONAL')."
  type        = string
  default     = "REGIONAL"
}

variable "db_tier" {
  description = "Cloud SQL machine tier."
  type        = string
  default     = "db-custom-2-8192"
}

variable "gcs_kms_key_name" {
  description = "Optional Cloud KMS cryptoKey resource ID for GCS CMEK encryption."
  type        = string
  default     = null
}

variable "kubeconfig_path" {
  description = "Path to kubeconfig file targeting the GKE cluster."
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

variable "service_account_name" {
  description = "Kubernetes ServiceAccount bound to GKE Workload Identity."
  type        = string
  default     = "experiment-tracker"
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

variable "trk_token" {
  description = "Optional explicit TRK_TOKEN bearer secret (generated automatically when null)."
  type        = string
  default     = null
  sensitive   = true
}

variable "labels" {
  description = "Common GCP resource labels."
  type        = map(string)
  default = {
    environment = "production"
    service     = "experiment-tracker"
  }
}
