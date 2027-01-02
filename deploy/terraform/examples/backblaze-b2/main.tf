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

  provider_preset      = "b2"
  endpoint             = var.b2_endpoint
  bucket               = var.b2_bucket
  region               = var.b2_region
  access_key           = var.b2_key_id
  secret_key           = var.b2_application_key
  virtual_hosted_style = true
  allow_http           = false
  create_bucket        = false
  database_url         = var.database_url
  database_schema      = var.database_schema
  trk_token            = var.trk_token

  create_namespace  = true
  namespace         = var.namespace
  create_k8s_secret = true
  secret_name       = "trk-credentials"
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
    yamlencode({
      s3 = nonsensitive(module.s3.helm_values.s3)
    }),
  ]
}
