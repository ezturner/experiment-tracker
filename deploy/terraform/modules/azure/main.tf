resource "random_password" "db" {
  count   = var.db_password == null ? 1 : 0
  length  = 32
  special = false
}

resource "random_password" "trk_token" {
  count   = var.generate_trk_token ? (var.trk_token == null ? 1 : 0) : 0
  length  = 48
  special = false
}

resource "azurerm_resource_group" "this" {
  count    = var.create_resource_group ? 1 : 0
  name     = var.resource_group_name
  location = var.location
  tags     = local.common_tags
}

locals {
  resource_group_name = var.create_resource_group ? azurerm_resource_group.this[0].name : var.resource_group_name
  db_password         = var.db_password != null ? var.db_password : random_password.db[0].result
  trk_token           = var.generate_trk_token ? (var.trk_token != null ? var.trk_token : random_password.trk_token[0].result) : (var.trk_token != null ? var.trk_token : "")

  default_storage_account_name = substr("${replace(var.name_prefix, "-", "")}trkobjects", 0, 24)
  effective_storage_account_name = (
    var.storage_account_name != null
    ? var.storage_account_name
    : local.default_storage_account_name
  )

  # RFC 3986 percent-encoding (%20 rather than application/x-www-form-urlencoded '+') for libpq/sqlx URLs.
  database_url = format(
    "postgresql://%s:%s@%s:5432/%s?sslmode=%s",
    replace(urlencode(var.db_username), "+", "%20"),
    replace(urlencode(local.db_password), "+", "%20"),
    azurerm_postgresql_flexible_server.postgres.fqdn,
    replace(urlencode(var.db_name), "+", "%20"),
    var.postgres_ssl_mode,
  )

  common_tags = merge(
    {
      "part-of"    = "experiment-tracker"
      "managed-by" = "opentofu"
    },
    var.tags,
  )
}

# ------------------------------------------------------------------------------
# Azure Database for PostgreSQL Flexible Server 17 (TLS Forced, PITR Enabled)
# ------------------------------------------------------------------------------

resource "azurerm_postgresql_flexible_server" "postgres" {
  name                          = "${var.name_prefix}-pg17"
  resource_group_name           = local.resource_group_name
  location                      = var.location
  version                       = var.postgres_version
  sku_name                      = var.db_sku_name
  storage_mb                    = var.db_storage_mb
  auto_grow_enabled             = var.db_auto_grow_enabled
  backup_retention_days         = var.backup_retention_days
  geo_redundant_backup_enabled  = var.geo_redundant_backup_enabled
  delegated_subnet_id           = var.delegated_subnet_id
  private_dns_zone_id           = var.private_dns_zone_id
  public_network_access_enabled = var.public_network_access_enabled

  administrator_login    = var.db_username
  administrator_password = local.db_password

  dynamic "high_availability" {
    for_each = var.high_availability_mode != null ? [var.high_availability_mode] : []
    content {
      mode = high_availability.value
    }
  }

  tags = local.common_tags

  lifecycle {
    ignore_changes = [
      zone,
      high_availability[0].standby_availability_zone,
    ]

    precondition {
      condition = (
        var.delegated_subnet_id == null
        ? (var.public_network_access_enabled == true)
        : (
          (var.private_dns_zone_id == null ? false : trimspace(var.private_dns_zone_id) != "") &&
          var.public_network_access_enabled == false
        )
      )
      error_message = "When delegated_subnet_id is set for private VNet injection, private_dns_zone_id must be non-empty and public_network_access_enabled must be false; when delegated_subnet_id is null, set public_network_access_enabled = true."
    }

    precondition {
      condition     = var.generate_trk_token ? true : var.trk_token != null
      error_message = "trk_token must be provided when generate_trk_token = false."
    }
  }
}

resource "azurerm_postgresql_flexible_server_configuration" "require_secure_transport" {
  name      = "require_secure_transport"
  server_id = azurerm_postgresql_flexible_server.postgres.id
  value     = "ON"
}

resource "azurerm_postgresql_flexible_server_database" "trk" {
  name      = var.db_name
  server_id = azurerm_postgresql_flexible_server.postgres.id
  charset   = "UTF8"
  collation = "en_US.utf8"
}

resource "azurerm_management_lock" "postgres" {
  count      = var.deletion_protection ? 1 : 0
  name       = "${var.name_prefix}-pg17-cannot-delete"
  scope      = azurerm_postgresql_flexible_server.postgres.id
  lock_level = "CanNotDelete"
  notes      = "Protects experiment-tracker PostgreSQL 17 catalog from accidental deletion."
}

# ------------------------------------------------------------------------------
# Azure Storage Account & Private Blob Container (TLS 1.2+, Versioning, Lifecycle)
# ------------------------------------------------------------------------------

resource "azurerm_storage_account" "objects" {
  name                            = local.effective_storage_account_name
  resource_group_name             = local.resource_group_name
  location                        = var.location
  account_tier                    = var.storage_account_tier
  account_replication_type        = var.storage_replication_type
  account_kind                    = "StorageV2"
  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = true
  allow_nested_items_to_be_public = false
  shared_access_key_enabled       = var.shared_access_key_enabled

  blob_properties {
    versioning_enabled = true

    delete_retention_policy {
      days = var.blob_delete_retention_days
    }

    container_delete_retention_policy {
      days = var.container_delete_retention_days
    }
  }

  tags = local.common_tags

  lifecycle {
    precondition {
      condition     = var.enable_workload_identity || var.shared_access_key_enabled
      error_message = "Either enable_workload_identity = true (recommended) or shared_access_key_enabled = true must be enabled so pods can authenticate to Azure Blob Storage."
    }
  }
}

resource "azurerm_storage_container" "objects" {
  name                  = var.storage_container_name
  storage_account_id    = azurerm_storage_account.objects.id
  container_access_type = "private"
}

resource "azurerm_storage_management_policy" "objects" {
  storage_account_id = azurerm_storage_account.objects.id

  rule {
    name    = "expire-noncurrent-versions-and-snapshots"
    enabled = true

    filters {
      prefix_match = ["${azurerm_storage_container.objects.name}/"]
      blob_types   = ["blockBlob"]
    }

    actions {
      version {
        delete_after_days_since_creation = var.noncurrent_version_expiration_days
      }
      snapshot {
        delete_after_days_since_creation_greater_than = var.noncurrent_version_expiration_days
      }
    }
  }
}

resource "azurerm_management_lock" "storage" {
  count      = var.deletion_protection ? 1 : 0
  name       = "${var.name_prefix}-storage-cannot-delete"
  scope      = azurerm_storage_account.objects.id
  lock_level = "CanNotDelete"
  notes      = "Protects experiment-tracker Azure Storage Account from accidental deletion."
}

# ------------------------------------------------------------------------------
# User-Assigned Managed Identity, Container-Scoped RBAC & AKS OIDC Federation
# ------------------------------------------------------------------------------

resource "azurerm_user_assigned_identity" "trk" {
  count               = var.enable_workload_identity ? 1 : 0
  name                = "${var.name_prefix}-aks-wi"
  resource_group_name = local.resource_group_name
  location            = var.location
  tags                = local.common_tags
}

resource "azurerm_role_assignment" "blob_contributor" {
  count                = var.enable_workload_identity ? 1 : 0
  scope                = azurerm_storage_container.objects.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.trk[0].principal_id
}

resource "azurerm_federated_identity_credential" "aks" {
  count                     = var.enable_workload_identity ? 1 : 0
  name                      = "${var.name_prefix}-aks-federated"
  user_assigned_identity_id = azurerm_user_assigned_identity.trk[0].id
  audience                  = ["api://AzureADTokenExchange"]
  issuer                    = var.aks_oidc_issuer_url != null ? var.aks_oidc_issuer_url : "https://oidc.prod-aks.azure.com/00000000-0000-0000-0000-000000000000/"
  subject                   = "system:serviceaccount:${var.kubernetes_namespace}:${var.kubernetes_service_account_name}"

  lifecycle {
    precondition {
      condition = (
        var.aks_oidc_issuer_url == null
        ? false
        : startswith(trimspace(var.aks_oidc_issuer_url), "https://")
      )
      error_message = "aks_oidc_issuer_url must be a valid https:// AKS OIDC issuer URL when enable_workload_identity = true."
    }
  }
}

# ------------------------------------------------------------------------------
# Optional Azure Key Vault Secrets
# ------------------------------------------------------------------------------

resource "azurerm_key_vault_secret" "trk_token" {
  count        = var.key_vault_id != null ? 1 : 0
  name         = "${var.name_prefix}-trk-token"
  value        = local.trk_token
  key_vault_id = var.key_vault_id
  tags         = local.common_tags
}

resource "azurerm_key_vault_secret" "database_url" {
  count        = var.key_vault_id != null ? 1 : 0
  name         = "${var.name_prefix}-trk-database-url"
  value        = local.database_url
  key_vault_id = var.key_vault_id
  tags         = local.common_tags
}
