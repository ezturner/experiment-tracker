provider "azurerm" {
  subscription_id = var.subscription_id
  features {}
}

provider "kubernetes" {
  config_path    = var.kubeconfig_path
  config_context = var.kube_context
}

provider "helm" {
  kubernetes {
    config_path    = var.kubeconfig_path
    config_context = var.kube_context
  }
}

module "azure" {
  source = "../../modules/azure"

  name_prefix                     = var.name_prefix
  location                        = var.location
  resource_group_name             = var.resource_group_name
  create_resource_group           = var.create_resource_group
  delegated_subnet_id             = var.delegated_subnet_id
  private_dns_zone_id             = var.private_dns_zone_id
  public_network_access_enabled   = false
  db_sku_name                     = var.db_sku_name
  geo_redundant_backup_enabled    = var.geo_redundant_backup_enabled
  high_availability_mode          = var.high_availability_mode
  storage_account_name            = var.storage_account_name
  storage_container_name          = var.storage_container_name
  storage_replication_type        = var.storage_replication_type
  shared_access_key_enabled       = false
  enable_workload_identity        = true
  aks_oidc_issuer_url             = var.aks_oidc_issuer_url
  kubernetes_namespace            = var.namespace
  kubernetes_service_account_name = var.service_account_name
  key_vault_id                    = var.key_vault_id
  deletion_protection             = var.deletion_protection
  trk_token                       = var.trk_token
  tags                            = var.tags
}

locals {
  azure_blob_env = [
    {
      name  = "TRK_AZURE_ACCOUNT"
      value = module.azure.storage_account_name
    },
    {
      name  = "TRK_AZURE_CONTAINER"
      value = module.azure.storage_container_name
    },
  ]
}

resource "kubernetes_namespace_v1" "tracker" {
  metadata {
    name = var.namespace
    labels = {
      "app.kubernetes.io/name" = "experiment-tracker"
    }
  }
}

# Native Azure Blob mode (`backends.blobs = "azure"`) authenticates via AKS Workload Identity
# federated OIDC tokens (`MicrosoftAzureBuilder::from_env()`), so `trk-credentials` only holds
# TRK_TOKEN and TRK_DATABASE_URL—zero static storage account keys in Kubernetes!
resource "kubernetes_secret_v1" "credentials" {
  metadata {
    name      = "trk-credentials"
    namespace = kubernetes_namespace_v1.tracker.metadata[0].name
  }

  type = "Opaque"

  data = {
    TRK_TOKEN        = module.azure.trk_token
    TRK_DATABASE_URL = module.azure.database_url
  }
}

module "helm" {
  source = "../../modules/helm-release"

  release_name     = "tracker"
  namespace        = kubernetes_namespace_v1.tracker.metadata[0].name
  create_namespace = false

  mode             = "cluster"
  replica_count    = var.replica_count
  router_replicas  = var.router_replicas
  image_repository = var.image_repository
  image_tag        = var.image_tag
  existing_secret  = kubernetes_secret_v1.credentials.metadata[0].name

  backends = {
    catalog        = "postgres"
    blobs          = "azure"
    nvme_cache_mib = 0
  }

  service_account = {
    create                          = true
    name                            = var.service_account_name
    automount_service_account_token = true
    annotations                     = module.azure.helm_values.serviceAccount.annotations
  }

  pod_labels = module.azure.helm_values.podLabels
  extra_env  = local.azure_blob_env

  metrics         = { enabled = var.enable_metrics }
  router_metrics  = { enabled = var.enable_metrics }
  service_monitor = { enabled = var.enable_service_monitor }
  network_policy  = { enabled = var.enable_network_policy }

  backup = {
    enabled          = var.backup.enabled
    schedule         = var.backup.schedule
    command          = var.backup.command
    args             = var.backup.args
    image_repository = var.backup.image_repository
    image_tag        = var.backup.image_tag
    existing_claim   = var.backup.existing_claim
    pod_labels       = module.azure.helm_values.podLabels
    extra_env        = local.azure_blob_env
  }
}
