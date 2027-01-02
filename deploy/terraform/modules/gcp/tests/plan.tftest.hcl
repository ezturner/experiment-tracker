mock_provider "google" {
  mock_resource "google_service_account" {
    defaults = {
      name  = "projects/my-gcp-project/serviceAccounts/trk-prod-trk@my-gcp-project.iam.gserviceaccount.com"
      email = "trk-prod-trk@my-gcp-project.iam.gserviceaccount.com"
    }
  }
}
mock_provider "random" {}

variables {
  project_id      = "my-gcp-project"
  region          = "us-central1"
  name_prefix     = "trk-prod"
  private_network = "projects/my-gcp-project/global/networks/gke-vpc"
}

run "cloudsql_pg17_gcs_hardening_and_workload_identity" {
  command = plan

  assert {
    condition     = google_sql_database_instance.postgres.database_version == "POSTGRES_17"
    error_message = "Cloud SQL must run POSTGRES_17."
  }

  assert {
    condition     = google_sql_database_instance.postgres.deletion_protection == true && google_sql_database_instance.postgres.settings[0].deletion_protection_enabled == true
    error_message = "Cloud SQL must enable both Terraform and GCP API deletion protection."
  }

  assert {
    condition     = google_sql_database_instance.postgres.settings[0].ip_configuration[0].ssl_mode == "ENCRYPTED_ONLY"
    error_message = "Cloud SQL must enforce ENCRYPTED_ONLY TLS connections."
  }

  assert {
    condition     = google_sql_database_instance.postgres.settings[0].backup_configuration[0].point_in_time_recovery_enabled == true
    error_message = "Cloud SQL must enable Point-in-Time Recovery (PITR)."
  }

  assert {
    condition = (
      google_storage_bucket.objects.uniform_bucket_level_access == true &&
      google_storage_bucket.objects.public_access_prevention == "enforced" &&
      google_storage_bucket.objects.versioning[0].enabled == true
    )
    error_message = "GCS bucket must enforce UBLA, public_access_prevention = 'enforced', and object versioning."
  }

  assert {
    condition     = google_storage_bucket_iam_member.object_user.role == "roles/storage.objectUser"
    error_message = "Service account must receive bucket-scoped roles/storage.objectUser (no project-wide bucket creation)."
  }

  assert {
    condition     = google_service_account_iam_member.workload_identity[0].member == "serviceAccount:my-gcp-project.svc.id.goog[experiments/experiment-tracker]"
    error_message = "Workload Identity binding must match GKE namespace and serviceAccount."
  }

  assert {
    condition     = output.s3_endpoint == "https://storage.googleapis.com" && output.s3_region == "us-central1"
    error_message = "Expected GCS S3-interop endpoint and lowercase region."
  }
}

run "reject_unreachable_cloudsql_without_private_network_or_ipv4" {
  command = plan

  variables {
    ipv4_enabled    = false
    private_network = null
  }

  expect_failures = [
    google_sql_database_instance.postgres,
  ]
}

run "reject_non_pg17_version" {
  command = plan

  variables {
    postgres_version = "POSTGRES_16"
  }

  expect_failures = [
    var.postgres_version,
  ]
}

run "reject_missing_token_when_generation_disabled" {
  command = plan

  variables {
    generate_trk_token = false
    trk_token          = null
  }

  expect_failures = [
    google_sql_database_instance.postgres,
  ]
}
