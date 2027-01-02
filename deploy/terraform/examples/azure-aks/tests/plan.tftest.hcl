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

mock_provider "kubernetes" {}
mock_provider "helm" {}
mock_provider "random" {}

variables {
  subscription_id     = "00000000-0000-0000-0000-000000000000"
  location            = "eastus2"
  resource_group_name = "rg-trk-prod"
  name_prefix         = "trk-prod"
  delegated_subnet_id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-trk-prod/providers/Microsoft.Network/virtualNetworks/aks-vnet/subnets/pg-delegated"
  private_dns_zone_id = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-trk-prod/providers/Microsoft.Network/privateDnsZones/privatelink.postgres.database.azure.com"
  aks_oidc_issuer_url = "https://eastus2.oic.prod-aks.azure.com/00000000-0000-0000-0000-000000000000/11111111-1111-1111-1111-111111111111/"
}

run "aks_workload_identity_native_azure_blob_helm_values" {
  command = apply

  variables {
    enable_metrics         = true
    enable_service_monitor = true
    enable_network_policy  = true
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).backends.blobs == "azure" && yamldecode(output.helm_values_yaml).backends.catalog == "postgres"
    error_message = "Expected backends.blobs = 'azure' and backends.catalog = 'postgres'."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).serviceAccount.annotations["azure.workload.identity/client-id"] == "11111111-2222-3333-4444-555555555555"
    error_message = "Expected azure.workload.identity/client-id annotation on ServiceAccount."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).podLabels["azure.workload.identity/use"] == "true"
    error_message = "Expected azure.workload.identity/use = 'true' pod label for AKS Workload Identity webhook."
  }

  assert {
    condition     = contains([for e in yamldecode(output.helm_values_yaml).extraEnv : "${e.name}=${e.value}"], "TRK_AZURE_ACCOUNT=trkprodtrkobjects")
    error_message = "Expected TRK_AZURE_ACCOUNT env var wired from Azure Storage Account."
  }

  assert {
    condition     = contains([for e in yamldecode(output.helm_values_yaml).extraEnv : "${e.name}=${e.value}"], "TRK_AZURE_CONTAINER=trk-objects")
    error_message = "Expected TRK_AZURE_CONTAINER env var wired from Azure Blob Container."
  }

  assert {
    condition = (
      yamldecode(output.helm_values_yaml).backup.podLabels["azure.workload.identity/use"] == "true" &&
      contains([for e in yamldecode(output.helm_values_yaml).backup.extraEnv : "${e.name}=${e.value}"], "TRK_AZURE_ACCOUNT=trkprodtrkobjects") &&
      contains([for e in yamldecode(output.helm_values_yaml).backup.extraEnv : "${e.name}=${e.value}"], "TRK_AZURE_CONTAINER=trk-objects")
    )
    error_message = "Expected backup CronJob values to inherit AKS Workload Identity pod label and TRK_AZURE_* environment variables."
  }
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

run "reject_backup_enabled_without_command" {
  command = plan

  variables {
    backup = {
      enabled  = true
      schedule = "0 3 * * *"
      command  = []
    }
  }

  expect_failures = [
    var.backup,
  ]
}
