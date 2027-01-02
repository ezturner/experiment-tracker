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

module "s3" {
  source = "../../modules/s3-compatible"

  provider_preset      = "rustfs"
  endpoint             = var.rustfs_endpoint
  bucket               = var.rustfs_bucket
  region               = var.rustfs_region
  access_key           = var.rustfs_access_key
  secret_key           = var.rustfs_secret_key
  virtual_hosted_style = false
  allow_http           = var.allow_http
  create_bucket        = var.create_bucket
  ca_bundle_pem        = var.ca_bundle_pem
  database_url         = var.database_url
  database_schema      = var.database_schema
  trk_token            = var.trk_token

  create_namespace  = true
  namespace         = var.namespace
  create_k8s_secret = true
  secret_name       = "trk-credentials"
}

locals {
  helm_overlay = merge(
    {
      s3 = nonsensitive(module.s3.helm_values.s3)
    },
    module.s3.ca_configmap_name != null ? {
      tls = {
        caBundle = {
          configMapName = module.s3.ca_configmap_name
          key           = "ca.crt"
        }
      }
    } : {},
  )
}

module "helm" {
  source = "../../modules/helm-release"

  release_name     = "tracker"
  namespace        = var.namespace
  create_namespace = false

  mode             = "cluster"
  replica_count    = var.replica_count
  router_replicas  = var.router_replicas
  image_repository = var.image_repository
  image_tag        = var.image_tag
  existing_secret  = module.s3.secret_name
  database_schema  = var.database_schema

  extra_values = [
    yamlencode(local.helm_overlay),
  ]
}
