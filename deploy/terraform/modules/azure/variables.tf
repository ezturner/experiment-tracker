variable "name_prefix" {
  description = "Resource name prefix (lowercase alphanumeric and hyphens, e.g. 'trk-prod')."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,24}[a-z0-9]$", var.name_prefix))
    error_message = "name_prefix must be 3-26 lowercase alphanumeric characters or hyphens, starting with a letter."
  }
}

variable "location" {
  description = "Azure region for PostgreSQL Flexible Server, Storage Account, and Managed Identity (e.g. 'eastus2')."
  type        = string
  default     = "eastus2"
}

variable "resource_group_name" {
  description = "Name of the target (or newly created when create_resource_group = true) Azure Resource Group."
  type        = string

  validation {
    condition     = length(trimspace(var.resource_group_name)) > 0
    error_message = "resource_group_name must not be empty."
  }
}

variable "create_resource_group" {
  description = "Create the Azure Resource Group instead of deploying into an existing Resource Group."
  type        = bool
  default     = false
}

variable "tags" {
  description = "Common Azure tags applied to all taggable resources (Azure forbids '<', '>', '%', '&', '\\', '?', and '/' in tag names)."
  type        = map(string)
  default     = {}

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

variable "deletion_protection" {
  description = "Create Azure Resource Manager CanNotDelete management locks on the PostgreSQL Flexible Server and Storage Account."
  type        = bool
  default     = true
}

# ------------------------------------------------------------------------------
# Azure Database for PostgreSQL Flexible Server 17
# ------------------------------------------------------------------------------

variable "postgres_version" {
  description = "Azure PostgreSQL Flexible Server major version (must target PostgreSQL 17)."
  type        = string
  default     = "17"

  validation {
    condition     = startswith(var.postgres_version, "17")
    error_message = "postgres_version must target PostgreSQL 17 ('17')."
  }
}

variable "db_sku_name" {
  description = "SKU name for Azure PostgreSQL Flexible Server (tier + compute family, e.g. 'GP_Standard_D2ds_v5')."
  type        = string
  default     = "GP_Standard_D2ds_v5"
}

variable "db_storage_mb" {
  description = "Allocated storage in MiB for Azure PostgreSQL Flexible Server (e.g. 32768, 65536, 131072, 262144)."
  type        = number
  default     = 65536
}

variable "db_auto_grow_enabled" {
  description = "Automatically grow PostgreSQL Flexible Server storage when free space runs low."
  type        = bool
  default     = true
}

variable "backup_retention_days" {
  description = "Point-in-Time Recovery (PITR) backup retention window in days (7-35)."
  type        = number
  default     = 14

  validation {
    condition     = var.backup_retention_days >= 7 && var.backup_retention_days <= 35
    error_message = "backup_retention_days must be between 7 and 35 days."
  }
}

variable "geo_redundant_backup_enabled" {
  description = "Replicate PostgreSQL Flexible Server backups to the paired Azure region for disaster recovery."
  type        = bool
  default     = false
}

variable "high_availability_mode" {
  description = "Optional High Availability mode ('ZoneRedundant' or 'SameZone'; null disables HA standby)."
  type        = string
  default     = "ZoneRedundant"

  validation {
    condition = (
      var.high_availability_mode == null
      ? true
      : contains(["ZoneRedundant", "SameZone"], var.high_availability_mode)
    )
    error_message = "high_availability_mode must be null, 'ZoneRedundant', or 'SameZone'."
  }
}

variable "delegated_subnet_id" {
  description = "VNet subnet ID delegated to Microsoft.DBforPostgreSQL/flexibleServers for private VNet injection."
  type        = string
  default     = null
}

variable "private_dns_zone_id" {
  description = "Private DNS Zone ID (*.postgres.database.azure.com) linked to the AKS VNet (required when delegated_subnet_id is set)."
  type        = string
  default     = null
}

variable "public_network_access_enabled" {
  description = "Permit public network access to PostgreSQL Flexible Server (must be false when delegated_subnet_id is configured)."
  type        = bool
  default     = false
}

variable "db_name" {
  description = "PostgreSQL database name created on the Flexible Server."
  type        = string
  default     = "trk"

  validation {
    condition     = can(regex("^[a-zA-Z_][a-zA-Z0-9_]{0,62}$", var.db_name))
    error_message = "db_name must be a valid PostgreSQL identifier."
  }
}

variable "db_username" {
  description = "Administrator PostgreSQL login username."
  type        = string
  default     = "trk"

  validation {
    condition     = can(regex("^[a-zA-Z_][a-zA-Z0-9_]{0,62}$", var.db_username))
    error_message = "db_username must be a valid PostgreSQL identifier."
  }
}

variable "db_password" {
  description = "Administrator PostgreSQL password. When null, a 32-character random password is generated."
  type        = string
  default     = null
  sensitive   = true
}

variable "postgres_ssl_mode" {
  description = "PostgreSQL sslmode query parameter appended to TRK_DATABASE_URL (TLS is enforced server-side via require_secure_transport = 'ON')."
  type        = string
  default     = "verify-full"

  validation {
    condition     = contains(["require", "verify-ca", "verify-full"], var.postgres_ssl_mode)
    error_message = "postgres_ssl_mode must be one of: require, verify-ca, verify-full."
  }
}

variable "database_schema" {
  description = "Optional PostgreSQL schema name for experiment-tracker tables."
  type        = string
  default     = ""
}

# ------------------------------------------------------------------------------
# Azure Storage Account & Blob Container
# ------------------------------------------------------------------------------

variable "storage_account_name" {
  description = "Globally unique Azure Storage Account name (3-24 lowercase letters and digits, no hyphens). Derived from name_prefix when null."
  type        = string
  default     = null

  validation {
    condition = (
      var.storage_account_name == null
      ? true
      : can(regex("^[a-z0-9]{3,24}$", var.storage_account_name))
    )
    error_message = "storage_account_name must be 3-24 lowercase alphanumeric characters (no hyphens)."
  }
}

variable "storage_container_name" {
  description = "Private Azure Blob container name for immutable Parquet segments and blobs (TRK_AZURE_CONTAINER)."
  type        = string
  default     = "trk-objects"

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$", var.storage_container_name))
    error_message = "storage_container_name must be 3-63 lowercase alphanumeric characters or hyphens."
  }
}

variable "storage_account_tier" {
  description = "Azure Storage Account performance tier ('Standard' or 'Premium')."
  type        = string
  default     = "Standard"

  validation {
    condition     = contains(["Standard", "Premium"], var.storage_account_tier)
    error_message = "storage_account_tier must be 'Standard' or 'Premium'."
  }
}

variable "storage_replication_type" {
  description = "Azure Storage Account replication strategy ('LRS', 'ZRS', 'GRS', 'RAGRS', 'GZRS', 'RAGZRS')."
  type        = string
  default     = "ZRS"

  validation {
    condition     = contains(["LRS", "GRS", "RAGRS", "ZRS", "GZRS", "RAGZRS"], var.storage_replication_type)
    error_message = "storage_replication_type must be one of: LRS, GRS, RAGRS, ZRS, GZRS, RAGZRS."
  }
}

variable "shared_access_key_enabled" {
  description = "Enable Storage Account shared access keys (defaults to false when using AKS Workload Identity / Entra ID RBAC)."
  type        = bool
  default     = false
}

variable "blob_delete_retention_days" {
  description = "Soft-delete retention window in days for deleted blobs (1-365)."
  type        = number
  default     = 14

  validation {
    condition     = var.blob_delete_retention_days >= 1 && var.blob_delete_retention_days <= 365
    error_message = "blob_delete_retention_days must be between 1 and 365."
  }
}

variable "container_delete_retention_days" {
  description = "Soft-delete retention window in days for deleted blob containers (1-365)."
  type        = number
  default     = 14

  validation {
    condition     = var.container_delete_retention_days >= 1 && var.container_delete_retention_days <= 365
    error_message = "container_delete_retention_days must be between 1 and 365."
  }
}

variable "noncurrent_version_expiration_days" {
  description = "Days after creation before noncurrent blob versions and snapshots are automatically deleted."
  type        = number
  default     = 30

  validation {
    condition     = var.noncurrent_version_expiration_days >= 1
    error_message = "noncurrent_version_expiration_days must be >= 1."
  }
}

# ------------------------------------------------------------------------------
# User-Assigned Managed Identity & AKS OIDC Workload Identity
# ------------------------------------------------------------------------------

variable "enable_workload_identity" {
  description = "Provision a User-Assigned Managed Identity with Storage Blob Data Contributor RBAC and an AKS OIDC federated identity credential."
  type        = bool
  default     = true
}

variable "aks_oidc_issuer_url" {
  description = "AKS cluster OIDC issuer URL (https://...; required when enable_workload_identity = true)."
  type        = string
  default     = null
}

variable "kubernetes_namespace" {
  description = "Kubernetes namespace running experiment-tracker pods (bound in federated OIDC subject)."
  type        = string
  default     = "experiments"
}

variable "kubernetes_service_account_name" {
  description = "Kubernetes ServiceAccount name bound in the AKS Workload Identity federated credential."
  type        = string
  default     = "experiment-tracker"
}

# ------------------------------------------------------------------------------
# Optional Azure Key Vault & Bearer Token
# ------------------------------------------------------------------------------

variable "key_vault_id" {
  description = "Optional existing Azure Key Vault resource ID where TRK_TOKEN and TRK_DATABASE_URL secrets will be stored."
  type        = string
  default     = null
}

variable "generate_trk_token" {
  description = "Automatically generate a 48-character random TRK_TOKEN when trk_token is null."
  type        = bool
  default     = true
}

variable "trk_token" {
  description = "Bearer token (TRK_TOKEN) for experiment-tracker API clients. Generated automatically (48 chars) when null and generate_trk_token = true."
  type        = string
  default     = null
  sensitive   = true

  validation {
    condition     = var.trk_token == null ? true : length(var.trk_token) >= 16
    error_message = "trk_token must be at least 16 characters when explicitly supplied."
  }
}
