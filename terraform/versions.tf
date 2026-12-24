terraform {
  required_version = ">= 1.10"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
  }

  # State storage was bootstrapped once with Azure CLI:
  #   rg-tfstate / sttfstateecomcs4f8r / container tfstate
  # Authentication uses the Azure CLI (AAD) identity; shared key is disabled.
  backend "azurerm" {
    resource_group_name  = "rg-tfstate"
    storage_account_name = "sttfstateecomcs4f8r"
    container_name       = "tfstate"
    key                  = "ecommerce.tfstate"
    use_azuread_auth     = true
  }
}
