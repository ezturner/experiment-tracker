mock_provider "cloudflare" {}
mock_provider "kubernetes" {}
mock_provider "helm" {}
mock_provider "random" {}

variables {
  cloudflare_account_id = "0123456789abcdef0123456789abcdef"
  r2_bucket_name        = "trk-prod-objects"
  r2_access_key_id      = "r2_example_access_key"
  r2_secret_access_key  = "r2_example_secret_key"
  database_url          = "postgresql://trk:secret@pg.example.internal:5432/trk?sslmode=verify-full"
}

run "r2_typed_helm_values_and_eu_jurisdiction" {
  command = apply

  variables {
    r2_jurisdiction       = "eu"
    enable_metrics        = true
    enable_network_policy = true
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).s3.endpoint == "https://0123456789abcdef0123456789abcdef.eu.r2.cloudflarestorage.com"
    error_message = "Expected EU jurisdiction R2 endpoint in helm_values_yaml."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).s3.region == "auto" && yamldecode(output.helm_values_yaml).s3.virtualHostedStyle == false && yamldecode(output.helm_values_yaml).s3.createBucket == false
    error_message = "Expected R2 region = 'auto', virtualHostedStyle = false, createBucket = false."
  }
}

run "reject_invalid_jurisdiction" {
  command = plan

  variables {
    r2_jurisdiction = "us"
  }

  expect_failures = [
    var.r2_jurisdiction,
  ]
}
