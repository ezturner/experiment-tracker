mock_provider "azurerm" {
  mock_resource "azurerm_postgresql_flexible_server" {
    defaults = {
      id   = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-trk-prod/providers/Microsoft.DBforPostgreSQL/flexibleServers/trk-prod-pg17"
      fqdn = "trk-prod-pg17.postgres.database.azure.com"
    }
  }

  mock_resource "azurerm_storage_account" {
    defaults = {
      id                    = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-trk-prod/providers/Microsoft.Storage/storageAccounts/trkprodtrkobjects"
      primary_blob_endpoint = "https://trkprodtrkobjects.blob.core.windows.net/"
    }
  }

  mock_resource "azurerm_storage_container" {
    defaults = {
      id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-trk-prod/providers/Microsoft.Storage/storageAccounts/trkprodtrkobjects/blobServices/default/containers/trk-objects"
    }
  }

  mock_resource "azurerm_user_assigned_identity" {
    defaults = {
      id           = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-trk-prod/providers/Microsoft.ManagedIdentity/userAssignedIdentities/trk-prod-aks-wi"
      client_id    = "11111111-2222-3333-4444-555555555555"
      principal_id = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    }
  }
}
mock_provider "random" {}

variables {
  name_prefix         = "trk-prod"
  location            = "eastus2"
  resource_group_name = "rg-trk-prod"
  delegated_subnet_id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-trk-prod/providers/Microsoft.Network/virtualNetworks/aks-vnet/subnets/pg-delegated"
  private_dns_zone_id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-trk-prod/providers/Microsoft.Network/privateDnsZones/privatelink.postgres.database.azure.com"
  aks_oidc_issuer_url = "https://eastus2.oic.prod-aks.azure.com/00000000-0000-0000-0000-000000000000/11111111-1111-1111-1111-111111111111/"
}

run "azure_pg17_blob_hardening_and_workload_identity" {
  command = apply

  assert {
    condition = (
      azurerm_storage_account.objects.tags["part-of"] == "experiment-tracker" &&
      azurerm_storage_account.objects.tags["managed-by"] == "opentofu" &&
      alltrue([for k in keys(azurerm_storage_account.objects.tags) : !strcontains(k, "/")])
    )
    error_message = "Default Azure tags must use ARM-safe tag names without '/'."
  }

  assert {
    condition     = azurerm_management_lock.postgres[0].lock_level == "CanNotDelete" && azurerm_management_lock.storage[0].lock_level == "CanNotDelete"
    error_message = "Expected CanNotDelete management locks on PostgreSQL Flexible Server and Storage Account by default."
  }

  assert {
    condition     = azurerm_postgresql_flexible_server.postgres.version == "17"
    error_message = "Azure PostgreSQL Flexible Server must target version '17'."
  }

  assert {
    condition     = azurerm_postgresql_flexible_server.postgres.backup_retention_days == 14 && azurerm_postgresql_flexible_server.postgres.public_network_access_enabled == false
    error_message = "Azure PostgreSQL Flexible Server must default to 14-day PITR retention and private VNet access."
  }

  assert {
    condition     = azurerm_postgresql_flexible_server_configuration.require_secure_transport.name == "require_secure_transport" && azurerm_postgresql_flexible_server_configuration.require_secure_transport.value == "ON"
    error_message = "Azure PostgreSQL Flexible Server must enforce require_secure_transport = 'ON'."
  }

  assert {
    condition     = azurerm_storage_account.objects.name == "trkprodtrkobjects"
    error_message = "Derived Azure Storage Account name must strip hyphens and stay <= 24 lowercase alphanumeric chars."
  }

  assert {
    condition = (
      azurerm_storage_account.objects.min_tls_version == "TLS1_2" &&
      azurerm_storage_account.objects.https_traffic_only_enabled == true &&
      azurerm_storage_account.objects.allow_nested_items_to_be_public == false &&
      azurerm_storage_account.objects.shared_access_key_enabled == false
    )
    error_message = "Azure Storage Account must enforce TLS 1.2+, HTTPS-only, no public blobs, and disabled shared access keys."
  }

  assert {
    condition     = azurerm_storage_account.objects.blob_properties[0].versioning_enabled == true
    error_message = "Azure Blob Storage versioning must be enabled."
  }

  assert {
    condition     = azurerm_storage_container.objects.container_access_type == "private"
    error_message = "Azure Blob container must be private."
  }

  assert {
    condition = (
      azurerm_role_assignment.blob_contributor[0].role_definition_name == "Storage Blob Data Contributor" &&
      azurerm_role_assignment.blob_contributor[0].scope == azurerm_storage_container.objects.id &&
      azurerm_role_assignment.blob_contributor[0].scope != azurerm_storage_account.objects.id &&
      endswith(azurerm_role_assignment.blob_contributor[0].scope, "/blobServices/default/containers/trk-objects")
    )
    error_message = "Storage Blob Data Contributor RBAC must be scoped strictly to the blob container (not account, resource group, or subscription)."
  }

  assert {
    condition     = azurerm_federated_identity_credential.aks[0].subject == "system:serviceaccount:experiments:experiment-tracker"
    error_message = "Federated identity credential subject must match AKS namespace and ServiceAccount."
  }
}

run "reject_delegated_subnet_without_private_dns_zone" {
  command = plan

  variables {
    private_dns_zone_id = null
  }

  expect_failures = [
    azurerm_postgresql_flexible_server.postgres,
  ]
}

run "reject_workload_identity_without_oidc_issuer" {
  command = plan

  variables {
    enable_workload_identity = true
    aks_oidc_issuer_url      = null
  }

  expect_failures = [
    azurerm_federated_identity_credential.aks,
  ]
}

run "reject_no_auth_mechanism_enabled" {
  command = plan

  variables {
    enable_workload_identity  = false
    shared_access_key_enabled = false
  }

  expect_failures = [
    azurerm_storage_account.objects,
  ]
}

run "reject_non_pg17_version" {
  command = plan

  variables {
    postgres_version = "16"
  }

  expect_failures = [
    var.postgres_version,
  ]
}

run "reject_invalid_azure_tag_key_with_slash" {
  command = plan

  variables {
    tags = {
      "app.kubernetes.io/name" = "experiment-tracker"
    }
  }

  expect_failures = [
    var.tags,
  ]
}
