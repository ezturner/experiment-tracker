mock_provider "kubernetes" {}
mock_provider "helm" {}
mock_provider "random" {}

variables {
  minio_endpoint   = "https://minio.storage.svc.cluster.local:9000"
  minio_bucket     = "trk-objects"
  minio_access_key = "minio-svc-access"
  minio_secret_key = "minio-svc-secret-key"
  database_url     = "postgresql://trk:secret@postgres.storage.svc.cluster.local:5432/trk?sslmode=verify-full"
}

run "minio_custom_ca_and_s3_ports_contract" {
  command = apply

  variables {
    ca_bundle_pem         = "-----BEGIN CERTIFICATE-----\nMIIB...\n-----END CERTIFICATE-----\n"
    enable_network_policy = true
    enable_metrics        = true
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).networkPolicy.egress.s3Ports == [443, 9000]
    error_message = "MinIO example must configure egress.s3Ports = [443, 9000] matching Wave 2 presets."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).s3.virtualHostedStyle == false && yamldecode(output.helm_values_yaml).s3.createBucket == false
    error_message = "Expected MinIO path-style addressing and createBucket = false."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).tls.caBundle.configMapName == "trk-ca-bundle"
    error_message = "Expected custom CA ConfigMap wired into tls.caBundle."
  }
}

run "reject_invalid_minio_endpoint" {
  command = plan

  variables {
    minio_endpoint = "minio.storage.svc.cluster.local:9000"
  }

  expect_failures = [
    var.minio_endpoint,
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
