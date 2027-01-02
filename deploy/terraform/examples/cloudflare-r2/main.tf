# Export CLOUDFLARE_API_TOKEN in your shell with R2 Storage Write permissions.
provider "cloudflare" {}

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

module "r2" {
  source = "../../modules/cloudflare-r2"

  account_id      = var.cloudflare_account_id
  bucket_name     = var.r2_bucket_name
  location        = var.r2_location
  jurisdiction    = var.r2_jurisdiction
  database_schema = var.database_schema
}

module "s3_secret" {
  source = "../../modules/s3-compatible"

  provider_preset      = "custom"
  endpoint             = module.r2.s3_endpoint
  bucket               = module.r2.s3_bucket_name
  region               = module.r2.s3_region
  access_key           = var.r2_access_key_id
  secret_key           = var.r2_secret_access_key
  virtual_hosted_style = module.r2.s3_virtual_hosted_style
  create_bucket        = module.r2.s3_create_bucket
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
  namespace        = module.s3_secret.namespace
  create_namespace = false

  mode             = "cluster"
  replica_count    = var.replica_count
  router_replicas  = var.router_replicas
  image_repository = var.image_repository
  image_tag        = var.image_tag
  existing_secret  = module.s3_secret.secret_name
  database_schema  = var.database_schema

  s3 = {
    auth_mode            = "secret"
    existing_secret      = module.s3_secret.secret_name
    endpoint             = module.r2.s3_endpoint
    bucket               = module.r2.s3_bucket_name
    region               = module.r2.s3_region
    virtual_hosted_style = module.r2.s3_virtual_hosted_style
    allow_http           = false
    create_bucket        = module.r2.s3_create_bucket
  }

  metrics         = { enabled = var.enable_metrics }
  router_metrics  = { enabled = var.enable_metrics }
  service_monitor = { enabled = var.enable_service_monitor }
  network_policy  = { enabled = var.enable_network_policy }
  backup          = var.backup
}
