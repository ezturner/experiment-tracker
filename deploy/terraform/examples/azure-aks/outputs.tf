output "postgres_fqdn" {
  description = "Azure PostgreSQL Flexible Server 17 FQDN."
  value       = module.azure.postgres_fqdn
}

output "storage_account_name" {
  description = "Azure Storage Account name (TRK_AZURE_ACCOUNT)."
  value       = module.azure.storage_account_name
}

output "storage_container_name" {
  description = "Azure Blob container name (TRK_AZURE_CONTAINER)."
  value       = module.azure.storage_container_name
}

output "managed_identity_client_id" {
  description = "User-Assigned Managed Identity Client ID bound to AKS Workload Identity."
  value       = module.azure.managed_identity_client_id
}

output "service_endpoint" {
  description = "Cluster-internal tracker Kubernetes Service URL."
  value       = module.helm.service_endpoint
}

output "helm_values_yaml" {
  description = "Rendered non-sensitive Helm chart values YAML passed to charts/experiment-tracker."
  value       = module.helm.helm_values_yaml
}

output "trk_token" {
  description = "Bearer token (TRK_TOKEN) for experiment-tracker API clients."
  value       = module.azure.trk_token
  sensitive   = true
}
