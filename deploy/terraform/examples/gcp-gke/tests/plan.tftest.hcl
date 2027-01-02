mock_provider "google" {
  mock_resource "google_service_account" {
    defaults = {
      name  = "projects/my-gcp-project/serviceAccounts/trk-prod-trk@my-gcp-project.iam.gserviceaccount.com"
      email = "trk-prod-trk@my-gcp-project.iam.gserviceaccount.com"
    }
  }
}

mock_provider "kubernetes" {}
mock_provider "helm" {}
mock_provider "random" {}

variables {
  project_id      = "my-gcp-project"
  region          = "us-central1"
  name_prefix     = "trk-prod"
  private_network = "projects/my-gcp-project/global/networks/gke-vpc"
}

run "gke_cloudsql_gcs_typed_helm_values" {
  command = apply

  variables {
    enable_metrics         = true
    enable_service_monitor = true
    enable_network_policy  = true
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).s3.endpoint == "https://storage.googleapis.com"
    error_message = "Expected GCS S3-interop endpoint in helm_values_yaml."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).s3.virtualHostedStyle == false && yamldecode(output.helm_values_yaml).s3.createBucket == false
    error_message = "Expected path-style addressing and createBucket = false for GCS."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).serviceAccount.annotations["iam.gke.io/gcp-service-account"] == "trk-prod-trk@my-gcp-project.iam.gserviceaccount.com"
    error_message = "Expected GKE Workload Identity annotation on ServiceAccount."
  }

  assert {
    condition     = yamldecode(output.helm_values_yaml).serviceMonitor.enabled == true && yamldecode(output.helm_values_yaml).networkPolicy.enabled == true
    error_message = "Expected ServiceMonitor and NetworkPolicy enabled."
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
