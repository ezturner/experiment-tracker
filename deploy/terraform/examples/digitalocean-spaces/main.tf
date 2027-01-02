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

locals {
  spaces_endpoint = (
    (var.spaces_endpoint == null ? false : trimspace(var.spaces_endpoint) != "")
    ? var.spaces_endpoint
    : "https://${var.do_region}.digitaloceanspaces.com"
  )
}

module "s3" {
  source = "../../modules/s3-compatible"

  provider_preset      = "custom"
  endpoint             = local.spaces_endpoint
  bucket               = var.spaces_bucket
  region               = var.do_region
  access_key           = var.spaces_access_key
  secret_key           = var.spaces_secret_key
  virtual_hosted_style = false
  allow_http           = false
  create_bucket        = false
  ca_bundle_pem        = var.ca_bundle_pem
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
  namespace        = module.s3.namespace
  create_namespace = false

  mode             = "cluster"
  replica_count    = var.replica_count
  router_replicas  = var.router_replicas
  image_repository = var.image_repository
  image_tag        = var.image_tag
  existing_secret  = module.s3.secret_name
  database_schema  = var.database_schema

  s3 = {
    auth_mode            = "secret"
    existing_secret      = module.s3.secret_name
    endpoint             = module.s3.s3_config.endpoint
    bucket               = module.s3.s3_config.bucket
    region               = module.s3.s3_config.region
    virtual_hosted_style = module.s3.s3_config.virtual_hosted_style
    allow_http           = module.s3.s3_config.allow_http
    create_bucket        = module.s3.s3_config.create_bucket
  }

  tls_ca_bundle = module.s3.ca_configmap_name != null ? {
    config_map_name = module.s3.ca_configmap_name
    key             = "ca.crt"
  } : {}

  network_policy = {
    enabled              = var.enable_network_policy
    egress_postgres_port = var.database_egress_port
  }

  metrics         = { enabled = var.enable_metrics }
  router_metrics  = { enabled = var.enable_metrics }
  service_monitor = { enabled = var.enable_service_monitor }
  backup          = var.backup
}
