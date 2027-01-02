terraform {
  required_version = ">= 1.6.0"

  # Production recommendation: uncomment and configure an encrypted Azure Blob remote backend.
  # backend "azurerm" {
  #   resource_group_name  = "rg-prod-tfstate"
  #   storage_account_name = "orgprodtfstate"
  #   container_name       = "tfstate"
  #   key                  = "experiment-tracker/azure-aks/terraform.tfstate"
  #   use_azuread_auth     = true
  # }

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.14"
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
