mock_provider "kubernetes" {}
mock_provider "helm" {}
mock_provider "random" {}

variables {
  do_region         = "nyc3"
  spaces_bucket     = "trk-prod-objects"
  spaces_access_key = "DO00EXAMPLEACCESSKEY"
  spaces_secret_key = "examplesecretkey0123456789abcdef"
  database_url      = "postgresql://trk:secret@private-db.db.ondigitalocean.com:25060/trk?sslmode=verify-full"
}

run "digitalocean_spaces_typed_helm_values" {
  command = apply

  variables {
    ca_bundle_pem         = "-----BEGIN CERTIFICATE-----\nMIIB...\n-----END CERTIFICATE-----\n"
    enable_metrics        = true
    enable_network_policy = true
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).s3.endpoint == "https://nyc3.digitaloceanspaces.com" && yamldecode(output.helm_values_yaml).s3.region == "nyc3"
    error_message = "Expected DigitalOcean Spaces nyc3 endpoint and region."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).s3.virtualHostedStyle == false && yamldecode(output.helm_values_yaml).s3.createBucket == false
    error_message = "Expected path-style requests and createBucket = false for DigitalOcean Spaces."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).networkPolicy.egress.postgresPort == 25060
    error_message = "Expected NetworkPolicy egress postgresPort = 25060 for DO Managed PostgreSQL."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).tls.caBundle.configMapName == "trk-ca-bundle"
    error_message = "Expected DO Managed Database CA ConfigMap wired into tls.caBundle."
  }
}

run "reject_invalid_do_region" {
  command = plan

  variables {
    do_region = "INVALID_UPPERCASE_REGION!"
  }

  expect_failures = [
    var.do_region,
  ]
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

run "reject_database_url_sslmode_disable" {
  command = plan

  variables {
    database_url = "postgresql://trk:secret@private-db.db.ondigitalocean.com:25060/trk?sslmode=disable"
  }

  expect_failures = [
    var.database_url,
  ]
}

run "reject_database_url_sslmode_prefer" {
  command = plan

  variables {
    database_url = "postgresql://trk:secret@private-db.db.ondigitalocean.com:25060/trk?sslmode=prefer"
  }

  expect_failures = [
    var.database_url,
  ]
}

run "reject_database_url_conflicting_ssl_params" {
  command = plan

  variables {
    database_url = "postgresql://trk:secret@private-db.db.ondigitalocean.com:25060/trk?sslmode=require&ssl-mode=disable"
  }

  expect_failures = [
    var.database_url,
  ]
}
