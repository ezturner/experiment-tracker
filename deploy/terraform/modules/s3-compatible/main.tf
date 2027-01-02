resource "random_password" "trk_token" {
  count   = var.generate_trk_token ? (var.trk_token == null ? 1 : 0) : 0
  length  = 48
  special = false
}

locals {
  trk_token     = var.generate_trk_token ? (var.trk_token != null ? var.trk_token : random_password.trk_token[0].result) : (var.trk_token != null ? var.trk_token : "")
  has_ca_bundle = trimspace(var.ca_bundle_pem) != ""

  b2_extracted_region = (
    can(regex("^https?://s3\\.([a-z0-9-]+)\\.backblazeb2\\.com", var.endpoint))
    ? regex("^https?://s3\\.([a-z0-9-]+)\\.backblazeb2\\.com", var.endpoint)[0]
    : "us-west-004"
  )

  preset_default_region = {
    minio      = "us-east-1"
    rustfs     = "us-east-1"
    b2         = local.b2_extracted_region
    "ceph-rgw" = "default"
    custom     = "us-east-1"
  }[var.provider_preset]

  effective_region = coalesce(var.region, local.preset_default_region)

  effective_virtual_hosted = (
    var.virtual_hosted_style != null
    ? var.virtual_hosted_style
    : (var.provider_preset == "b2")
  )

  effective_create_bucket = (
    var.create_bucket != null
    ? var.create_bucket
    : false
  )

  effective_namespace = var.create_namespace ? kubernetes_namespace_v1.this[0].metadata[0].name : var.namespace

  common_labels = merge(
    {
      "app.kubernetes.io/name"       = "experiment-tracker"
      "app.kubernetes.io/managed-by" = "opentofu"
    },
    var.labels,
  )
}

resource "terraform_data" "validate_tls" {
  input = {
    endpoint   = var.endpoint
    allow_http = var.allow_http
  }

  lifecycle {
    precondition {
      condition     = var.allow_http ? true : startswith(var.endpoint, "https://")
      error_message = "Plaintext http:// S3 endpoint requires allow_http = true; use https:// in production."
    }
    precondition {
      condition     = var.generate_trk_token ? true : var.trk_token != null
      error_message = "trk_token must be provided when generate_trk_token = false."
    }
    precondition {
      condition = (
        var.provider_preset == "b2"
        ? (var.region == null ? can(regex("^https?://s3\\.([a-z0-9-]+)\\.backblazeb2\\.com", var.endpoint)) : true)
        : true
      )
      error_message = "When provider_preset = 'b2' and region is null, endpoint must match 'https://s3.<region>.backblazeb2.com' so the signing region can be inferred (or set region explicitly)."
    }
  }
}

resource "kubernetes_namespace_v1" "this" {
  count = var.create_namespace ? 1 : 0

  metadata {
    name   = var.namespace
    labels = local.common_labels
  }
}

resource "kubernetes_secret_v1" "credentials" {
  count = var.create_k8s_secret ? 1 : 0

  metadata {
    name      = var.secret_name
    namespace = local.effective_namespace
    labels    = local.common_labels
  }

  type = "Opaque"

  # Exact 7 secret keys referenced by charts/experiment-tracker/templates/server.yaml in cluster mode.
  data = {
    TRK_TOKEN         = local.trk_token
    TRK_DATABASE_URL  = var.database_url
    TRK_S3_ENDPOINT   = var.endpoint
    TRK_S3_BUCKET     = var.bucket
    TRK_S3_REGION     = local.effective_region
    TRK_S3_ACCESS_KEY = var.access_key
    TRK_S3_SECRET_KEY = var.secret_key
  }

  depends_on = [terraform_data.validate_tls]
}

resource "kubernetes_config_map_v1" "ca_bundle" {
  count = local.has_ca_bundle ? 1 : 0

  metadata {
    name      = var.ca_configmap_name
    namespace = local.effective_namespace
    labels    = local.common_labels
  }

  data = {
    (var.ca_configmap_key) = var.ca_bundle_pem
  }
}
