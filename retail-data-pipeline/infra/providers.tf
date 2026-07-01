terraform {
  required_version = ">= 1.6.0"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.100"
    }
  }

  backend "azurerm" {
    # Remote state config supplied via -backend-config at `terraform init`
    # time (resource_group_name, storage_account_name, container_name, key)
    # so credentials never live in version control.
  }
}

provider "azurerm" {
  features {}
}
