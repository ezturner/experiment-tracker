terraform {
  required_version = ">= 1.6.0"

  # Production recommendation: uncomment and configure an encrypted remote S3 backend.
  # backend "s3" {
  #   bucket         = "org-prod-tfstate"
  #   key            = "experiment-tracker/aws-eks-irsa/terraform.tfstate"
  #   region         = "us-west-2"
  #   encrypt        = true
  #   kms_key_id     = "arn:aws:kms:us-west-2:123456789012:key/00000000-0000-0000-0000-000000000000"
  #   dynamodb_table = "org-prod-tfstate-locks"
  # }

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.80"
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
