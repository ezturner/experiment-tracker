terraform {
  required_version = ">= 1.6.0"

  # Production recommendation: uncomment and configure an encrypted remote GCS backend.
  # backend "gcs" {
  #   bucket             = "org-prod-tfstate"
  #   prefix             = "experiment-tracker/gcp-gke"
  #   kms_encryption_key = "projects/my-project/locations/us-central1/keyRings/tfstate/cryptoKeys/state"
  # }

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.20"
    }
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.35"
    }
    helm = {
      source  = "hashicorp/helm"
      version = "~> 2.16"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
}
