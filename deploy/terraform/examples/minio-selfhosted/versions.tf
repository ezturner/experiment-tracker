terraform {
  required_version = ">= 1.6.0"

  # Production recommendation: configure an encrypted remote backend (e.g. S3-compatible or Kubernetes secret backend).

  required_providers {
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
