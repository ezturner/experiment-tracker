resource "random_password" "trk_token" {
  count   = var.trk_token == null ? 1 : 0
  length  = 48
  special = false
}

locals {
  trk_token  = var.trk_token != null ? var.trk_token : random_password.trk_token[0].result
  account_lc = lower(var.account_id)

  # Cloudflare R2 uses `<account_id>.r2.cloudflarestorage.com` for `default`/`us` and
  # `<account_id>.<jurisdiction>.r2.cloudflarestorage.com` for `eu` and `fedramp` jurisdictions.
  s3_endpoint = (
    contains(["default", "us"], var.jurisdiction)
    ? "https://${local.account_lc}.r2.cloudflarestorage.com"
    : "https://${local.account_lc}.${var.jurisdiction}.r2.cloudflarestorage.com"
  )
}

resource "cloudflare_r2_bucket" "objects" {
  account_id    = local.account_lc
  name          = var.bucket_name
  location      = var.location
  jurisdiction  = var.jurisdiction
  storage_class = var.storage_class
  force_destroy = var.force_destroy
}

resource "cloudflare_r2_bucket_lifecycle" "objects" {
  account_id   = local.account_lc
  bucket_name  = cloudflare_r2_bucket.objects.name
  jurisdiction = var.jurisdiction

  rules = [
    {
      id      = "abort-incomplete-multipart-uploads"
      enabled = true
      conditions = {
        prefix = ""
      }
      abort_multipart_uploads_transition = {
        condition = {
          type    = "Age"
          max_age = var.abort_incomplete_multipart_days * 86400
        }
      }
    },
  ]
}

resource "cloudflare_r2_bucket_cors" "objects" {
  count        = length(var.cors_rules) > 0 ? 1 : 0
  account_id   = local.account_lc
  bucket_name  = cloudflare_r2_bucket.objects.name
  jurisdiction = var.jurisdiction

  rules = [
    for idx, rule in var.cors_rules : {
      id = coalesce(rule.id, "cors-rule-${idx}")
      allowed = {
        origins = rule.allowed_origins
        methods = rule.allowed_methods
        headers = rule.allowed_headers
      }
      expose_headers  = rule.expose_headers
      max_age_seconds = rule.max_age_seconds
    }
  ]
}
