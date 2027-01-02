variable "subscription_id" {
  description = "Azure Subscription ID where AKS, PostgreSQL Flexible Server 17, and Azure Blob Storage reside."
  type        = string
}

variable "location" {
  description = "Azure region for PostgreSQL Flexible Server 17, Storage Account, and Managed Identity."
  type        = string
  default     = "eastus2"
}

variable "resource_group_name" {
  description = "Azure Resource Group name."
  type        = string
  default     = "rg-trk-prod"
}

variable "create_resource_group" {
  description = "Create the Azure Resource Group instead of deploying into an existing Resource Group."
  type        = bool
  default     = false
}

variable "name_prefix" {
  description = "Resource name prefix for Azure resources."
  type        = string
  default     = "trk-prod"
}

variable "delegated_subnet_id" {
  description = "AKS VNet subnet ID delegated to Microsoft.DBforPostgreSQL/flexibleServers."
  type        = string
}

variable "private_dns_zone_id" {
  description = "Private DNS Zone ID (*.postgres.database.azure.com) linked to the AKS VNet."
  type        = string
}

variable "db_sku_name" {
  description = "Azure PostgreSQL Flexible Server 17 SKU."
  type        = string
  default     = "GP_Standard_D2ds_v5"
}

variable "geo_redundant_backup_enabled" {
  description = "Enable geo-redundant PITR backups to the paired Azure region."
  type        = bool
  default     = false
}

variable "high_availability_mode" {
  description = "PostgreSQL Flexible Server HA mode ('ZoneRedundant', 'SameZone', or null)."
  type        = string
  default     = "ZoneRedundant"
}

variable "storage_account_name" {
  description = "Optional globally unique Azure Storage Account name (3-24 lowercase alphanumeric chars; derived from name_prefix when null)."
  type        = string
  default     = null
}

variable "storage_container_name" {
  description = "Private Azure Blob container name (TRK_AZURE_CONTAINER)."
  type        = string
  default     = "trk-objects"
}

variable "storage_replication_type" {
  description = "Azure Storage Account replication strategy ('LRS', 'ZRS', 'GRS', 'RAGRS', 'GZRS', 'RAGZRS')."
  type        = string
  default     = "ZRS"
}

variable "aks_oidc_issuer_url" {
  description = "AKS OIDC issuer URL (`az aks show -g <rg> -n <cluster> --query oidcIssuerProfile.issuerUrl -o tsv`)."
  type        = string
}

variable "key_vault_id" {
  description = "Optional existing Azure Key Vault resource ID to back up TRK_TOKEN and TRK_DATABASE_URL."
  type        = string
  default     = null
}

variable "kubeconfig_path" {
  description = "Path to kubeconfig file targeting the AKS cluster."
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
  description = "Kubernetes ServiceAccount annotated for AKS Workload Identity."
  type        = string
  default     = "experiment-tracker"
}

variable "image_repository" {
  description = "Container image repository for experiment-tracker (must be built with `--features cloud-storage` for native Azure Blob support)."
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

variable "trk_token" {
  description = "Optional explicit TRK_TOKEN bearer secret (generated automatically when null)."
  type        = string
  default     = null
  sensitive   = true
}

variable "deletion_protection" {
  description = "Create Azure Resource Manager CanNotDelete management locks on PostgreSQL Flexible Server and the Storage Account."
  type        = bool
  default     = true
}

variable "tags" {
  description = "Common Azure resource tags (Azure forbids '<', '>', '%', '&', '\\', '?', and '/' in tag names)."
  type        = map(string)
  default = {
    Environment = "production"
    Service     = "experiment-tracker"
  }

  validation {
    condition = alltrue([
      for k in keys(var.tags) : (
        length(trimspace(k)) > 0 &&
        length(k) <= 512 &&
        !can(regex("[<>%&\\\\?/]", k))
      )
    ])
    error_message = "Azure tag names must be non-empty (<= 512 chars) and cannot contain '<', '>', '%', '&', '\\', '?', or '/'."
  }
}
