mock_provider "kubernetes" {}
mock_provider "helm" {}
mock_provider "random" {}

variables {
  rustfs_endpoint   = "https://rustfs.storage.svc.cluster.local:9000"
  rustfs_bucket     = "trk"
  rustfs_access_key = "rustfs-access"
  rustfs_secret_key = "rustfs-secret-key"
  database_url      = "postgresql://trk:secret@postgres.storage.svc.cluster.local:5432/trk?sslmode=verify-full"
}

run "rustfs_s3_ports_and_typed_contract" {
  command = apply

  variables {
    enable_network_policy = true
    enable_metrics        = true
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).networkPolicy.egress.s3Ports == [443, 9000]
    error_message = "RustFS example must configure egress.s3Ports = [443, 9000] matching Wave 2 presets."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).s3.virtualHostedStyle == false && yamldecode(output.helm_values_yaml).s3.createBucket == false
    error_message = "Expected RustFS path-style addressing and createBucket = false in production."
  }
}

run "reject_invalid_rustfs_endpoint" {
  command = plan

  variables {
    rustfs_endpoint = "rustfs.storage.svc.cluster.local:9000"
  }

  expect_failures = [
    var.rustfs_endpoint,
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
