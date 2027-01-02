output "resource_group_name" {
  description = "Azure Resource Group hosting PostgreSQL Flexible Server and Blob Storage."
  value       = local.resource_group_name
}

output "database_url" {
  description = "PostgreSQL 17 Flexible Server connection URL with RFC 3986 percent-encoding and TLS sslmode."
  value       = local.database_url
  sensitive   = true
}

output "postgres_fqdn" {
  description = "FQDN of the Azure PostgreSQL Flexible Server 17 instance."
  value       = azurerm_postgresql_flexible_server.postgres.fqdn
}

output "storage_account_name" {
  description = "Azure Storage Account name (TRK_AZURE_ACCOUNT)."
  value       = azurerm_storage_account.objects.name
}

output "storage_account_id" {
  description = "Azure Resource Manager ID of the Storage Account."
  value       = azurerm_storage_account.objects.id
}

output "storage_primary_blob_endpoint" {
  description = "HTTPS primary Blob endpoint URL of the Azure Storage Account."
  value       = azurerm_storage_account.objects.primary_blob_endpoint
}

output "storage_container_name" {
  description = "Private Azure Blob container name (TRK_AZURE_CONTAINER)."
  value       = azurerm_storage_container.objects.name
}

output "storage_primary_access_key" {
  description = "Primary Storage Account access key (null when shared_access_key_enabled = false)."
  value       = var.shared_access_key_enabled ? azurerm_storage_account.objects.primary_access_key : null
  sensitive   = true
}

output "managed_identity_id" {
  description = "Resource ID of the User-Assigned Managed Identity (null when enable_workload_identity = false)."
  value       = var.enable_workload_identity ? azurerm_user_assigned_identity.trk[0].id : null
}

output "managed_identity_client_id" {
  description = "Client ID annotated on the Kubernetes ServiceAccount (`azure.workload.identity/client-id`)."
  value       = var.enable_workload_identity ? azurerm_user_assigned_identity.trk[0].client_id : null
}

output "managed_identity_principal_id" {
  description = "Entra ID Principal ID assigned Storage Blob Data Contributor on the container."
  value       = var.enable_workload_identity ? azurerm_user_assigned_identity.trk[0].principal_id : null
}

output "trk_token" {
  description = "Bearer token (TRK_TOKEN) configured for experiment-tracker clients."
  value       = local.trk_token
  sensitive   = true
}

output "helm_values" {
  description = "Non-secret structured Helm chart values map for native Azure Blob (`backends.blobs = 'azure'`, requires `--features cloud-storage`)."
  value = {
    mode           = "cluster"
    databaseSchema = var.database_schema
    backends = {
      catalog      = "postgres"
      blobs        = "azure"
      nvmeCacheMiB = 0
    }
    serviceAccount = {
      create                       = true
      name                         = var.kubernetes_service_account_name
      automountServiceAccountToken = var.enable_workload_identity
      annotations = var.enable_workload_identity ? {
        "azure.workload.identity/client-id" = azurerm_user_assigned_identity.trk[0].client_id
      } : {}
    }
    podLabels = var.enable_workload_identity ? {
      "azure.workload.identity/use" = "true"
    } : {}
    extraEnv = [
      {
        name  = "TRK_AZURE_ACCOUNT"
        value = azurerm_storage_account.objects.name
      },
      {
        name  = "TRK_AZURE_CONTAINER"
        value = azurerm_storage_container.objects.name
      },
    ]
    backup = {
      podLabels = var.enable_workload_identity ? {
        "azure.workload.identity/use" = "true"
      } : {}
      extraEnv = [
        {
          name  = "TRK_AZURE_ACCOUNT"
          value = azurerm_storage_account.objects.name
        },
        {
          name  = "TRK_AZURE_CONTAINER"
          value = azurerm_storage_container.objects.name
        },
      ]
    }
  }
}
