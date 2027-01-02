mock_provider "kubernetes" {}
mock_provider "helm" {}
mock_provider "random" {}

variables {
  b2_endpoint        = "https://s3.us-west-004.backblazeb2.com"
  b2_bucket          = "org-trk-prod-objects"
  b2_key_id          = "004examplekeyid"
  b2_application_key = "K004examplesecretkey"
  database_url       = "postgresql://trk:secret@pg.example.internal:5432/trk?sslmode=verify-full"
}

run "backblaze_b2_extracted_region_and_virtual_hosted_contract" {
  command = apply

  variables {
    enable_metrics        = true
    enable_network_policy = true
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).s3.region == "us-west-004"
    error_message = "Expected Backblaze B2 region 'us-west-004' extracted into helm_values_yaml."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).s3.virtualHostedStyle == true && yamldecode(output.helm_values_yaml).s3.createBucket == false
    error_message = "Expected Backblaze B2 virtualHostedStyle = true and createBucket = false."
  }
}

run "reject_backup_without_command" {
  command = plan

  variables {
    backup = {
      enabled  = true
      schedule = "0 3 * * *"
      command  = []
    }
  }

  expect_failures = [
    var.backup,
  ]
}
