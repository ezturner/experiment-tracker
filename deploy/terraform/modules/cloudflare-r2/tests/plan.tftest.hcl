mock_provider "cloudflare" {}

variables {
  account_id  = "0123456789ABCDEF0123456789abcdef"
  bucket_name = "trk-prod-objects"
}

run "default_jurisdiction_endpoint_and_lifecycle" {
  command = plan

  assert {
    condition     = output.s3_endpoint == "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com"
    error_message = "Expected lowercase default R2 endpoint without jurisdiction label."
  }

  assert {
    condition     = output.s3_region == "auto" && output.s3_virtual_hosted_style == false && output.s3_create_bucket == false
    error_message = "Expected R2 region = 'auto', virtual_hosted_style = false, and create_bucket = false."
  }

  assert {
    condition     = cloudflare_r2_bucket_lifecycle.objects.rules[0].abort_multipart_uploads_transition.condition.max_age == 604800
    error_message = "Expected 7-day (604800s) incomplete multipart upload abort rule."
  }
}

run "eu_jurisdiction_endpoint" {
  command = plan

  variables {
    jurisdiction = "eu"
  }

  assert {
    condition     = output.s3_endpoint == "https://0123456789abcdef0123456789abcdef.eu.r2.cloudflarestorage.com"
    error_message = "Expected EU jurisdiction label in R2 S3 endpoint."
  }
}

run "fedramp_jurisdiction_and_cors" {
  command = plan

  variables {
    jurisdiction = "fedramp"
    cors_rules = [
      {
        id              = "allow-ui"
        allowed_origins = ["https://trk.example.gov"]
        allowed_methods = ["GET", "HEAD"]
      },
    ]
  }

  assert {
    condition     = output.s3_endpoint == "https://0123456789abcdef0123456789abcdef.fedramp.r2.cloudflarestorage.com"
    error_message = "Expected FedRAMP jurisdiction label in R2 S3 endpoint."
  }

  assert {
    condition     = length(cloudflare_r2_bucket_cors.objects) == 1
    error_message = "Expected CORS resource when cors_rules is non-empty."
  }
}

run "reject_invalid_account_id" {
  command = plan

  variables {
    account_id = "not-a-32-char-hex-id"
  }

  expect_failures = [
    var.account_id,
  ]
}

run "reject_unsupported_jurisdiction" {
  command = plan

  variables {
    jurisdiction = "us"
  }

  expect_failures = [
    var.jurisdiction,
  ]
}
