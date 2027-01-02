provider "google" {
  project = var.project_id
  region  = var.region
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

module "gcp" {
  source = "../../modules/gcp"

  project_id                      = var.project_id
  region                          = var.region
  name_prefix                     = var.name_prefix
  private_network                 = var.private_network
  ipv4_enabled                    = false
  availability_type               = var.availability_type
  db_tier                         = var.db_tier
  gcs_kms_key_name                = var.gcs_kms_key_name
  enable_workload_identity        = true
  create_hmac_key                 = true
  kubernetes_namespace            = var.namespace
  kubernetes_service_account_name = var.service_account_name
  trk_token                       = var.trk_token
  labels                          = var.labels
}

resource "kubernetes_namespace_v1" "tracker" {
  metadata {
    name = var.namespace
    labels = {
      "app.kubernetes.io/name" = "experiment-tracker"
    }
  }
}

resource "kubernetes_secret_v1" "credentials" {
  metadata {
    name      = "trk-credentials"
    namespace = kubernetes_namespace_v1.tracker.metadata[0].name
  }

  type = "Opaque"

  data = {
    TRK_TOKEN         = module.gcp.trk_token
    TRK_DATABASE_URL  = module.gcp.database_url
    TRK_S3_ACCESS_KEY = module.gcp.hmac_access_id
    TRK_S3_SECRET_KEY = module.gcp.hmac_secret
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

  service_account = {
    create                          = true
    name                            = var.service_account_name
    automount_service_account_token = true
    annotations                     = module.gcp.helm_values.serviceAccount.annotations
  }

  s3 = {
    auth_mode            = "secret"
    endpoint             = module.gcp.s3_endpoint
    bucket               = module.gcp.gcs_bucket_name
    region               = module.gcp.s3_region
    virtual_hosted_style = false
    allow_http           = false
    create_bucket        = false
  }

  metrics         = { enabled = var.enable_metrics }
  router_metrics  = { enabled = var.enable_metrics }
  service_monitor = { enabled = var.enable_service_monitor }
  network_policy  = { enabled = var.enable_network_policy }
  backup          = var.backup
}
