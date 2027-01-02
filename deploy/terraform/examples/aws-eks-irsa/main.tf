provider "aws" {
  region = var.aws_region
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

module "aws" {
  source = "../../modules/aws"

  name_prefix                     = var.name_prefix
  vpc_id                          = var.vpc_id
  subnet_ids                      = var.private_subnet_ids
  allowed_security_group_ids      = var.eks_node_security_group_ids
  allowed_cidr_blocks             = var.allowed_cidr_blocks
  db_instance_class               = var.db_instance_class
  multi_az                        = var.multi_az
  postgres_ssl_mode               = var.postgres_ssl_mode
  rds_kms_key_arn                 = var.rds_kms_key_arn
  s3_kms_key_arn                  = var.s3_kms_key_arn
  crr_destination_bucket_arn      = var.crr_destination_bucket_arn
  crr_destination_kms_key_arn     = var.crr_destination_kms_key_arn
  enable_irsa                     = true
  eks_oidc_provider_arn           = var.eks_oidc_provider_arn
  eks_oidc_issuer_url             = var.eks_oidc_issuer_url
  kubernetes_namespace            = var.namespace
  kubernetes_service_account_name = var.service_account_name
  trk_token                       = var.trk_token
  tags                            = var.tags
}

locals {
  has_rds_ca_bundle = trimspace(var.rds_ca_bundle_pem) != ""

  helm_overlay = merge(
    {
      serviceAccount = merge(
        module.aws.helm_values.serviceAccount,
        {
          automountServiceAccountToken = var.enable_keyless_irsa
        },
      )
      s3 = merge(
        module.aws.helm_values.s3,
        {
          authMode = var.enable_keyless_irsa ? "irsa" : "secret"
        },
      )
    },
    local.has_rds_ca_bundle ? {
      tls = {
        caBundle = {
          configMapName = kubernetes_config_map_v1.rds_ca_bundle[0].metadata[0].name
          key           = "ca.crt"
        }
      }
    } : {},
  )
}

resource "kubernetes_namespace_v1" "tracker" {
  metadata {
    name = var.namespace
    labels = {
      "app.kubernetes.io/name" = "experiment-tracker"
    }
  }
}

resource "kubernetes_config_map_v1" "rds_ca_bundle" {
  count = local.has_rds_ca_bundle ? 1 : 0

  metadata {
    name      = "trk-rds-ca-bundle"
    namespace = kubernetes_namespace_v1.tracker.metadata[0].name
  }

  data = {
    "ca.crt" = var.rds_ca_bundle_pem
  }
}

# Chart v0.1.0 requires TRK_S3_ACCESS_KEY and TRK_S3_SECRET_KEY in existingSecret (`enable_keyless_irsa = false`).
# Set `enable_keyless_irsa = true` once Wave 2 chart + P3a-2 runtime ambient AWS credential support are active.
resource "kubernetes_secret_v1" "credentials" {
  metadata {
    name      = "trk-credentials"
    namespace = kubernetes_namespace_v1.tracker.metadata[0].name
  }

  type = "Opaque"

  data = merge(
    {
      TRK_TOKEN        = module.aws.trk_token
      TRK_DATABASE_URL = module.aws.database_url
      TRK_S3_ENDPOINT  = module.aws.s3_endpoint
      TRK_S3_BUCKET    = module.aws.s3_bucket_name
      TRK_S3_REGION    = module.aws.s3_region
    },
    var.enable_keyless_irsa ? {} : {
      TRK_S3_ACCESS_KEY = var.s3_access_key != null ? var.s3_access_key : ""
      TRK_S3_SECRET_KEY = var.s3_secret_key != null ? var.s3_secret_key : ""
    },
  )

  lifecycle {
    precondition {
      condition = (
        var.enable_keyless_irsa
        ? true
        : (
          (var.s3_access_key == null ? false : trimspace(var.s3_access_key) != "") &&
          (var.s3_secret_key == null ? false : trimspace(var.s3_secret_key) != "")
        )
      )
      error_message = "s3_access_key and s3_secret_key must be non-empty when enable_keyless_irsa = false (required by chart v0.1.0)."
    }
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

  extra_values = [
    yamlencode(local.helm_overlay),
  ]
}
