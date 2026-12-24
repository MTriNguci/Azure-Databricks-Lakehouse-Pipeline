provider "azurerm" {
  features {}
  subscription_id     = var.subscription_id
  storage_use_azuread = true
}

# The workspace was created through the Azure portal (myAzFreeResource) and is
# referenced read-only. Recreating it through Terraform would rebuild the
# managed resource group and lose Unity Catalog wiring.
data "azurerm_databricks_workspace" "this" {
  name                = var.workspace_name
  resource_group_name = var.workspace_resource_group
}

resource "azurerm_resource_group" "lake" {
  name     = var.lake_resource_group
  location = var.location
}

resource "azurerm_storage_account" "lake" {
  name                            = var.lake_storage_account
  resource_group_name             = azurerm_resource_group.lake.name
  location                        = azurerm_resource_group.lake.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  account_kind                    = "StorageV2"
  is_hns_enabled                  = true
  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = true
  allow_nested_items_to_be_public = false
  shared_access_key_enabled       = false
}

resource "azurerm_storage_container" "lake" {
  name                  = var.lake_container
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

# Access connectors live in the Databricks-managed resource groups
# (myAzMRG for the old southeastasia workspace, myMRG for the eastus workspace);
# only the grants on the project lake are managed here.
resource "azurerm_role_assignment" "uc_lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = var.access_connector_principal_id
}

resource "azurerm_role_assignment" "uc_lake_eus" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = var.access_connector_eastus_principal_id
}

resource "azurerm_role_assignment" "user_lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = var.user_object_id
}

resource "azurerm_consumption_budget_subscription" "monthly" {
  for_each = var.budgets

  name            = each.key
  subscription_id = "/subscriptions/${var.subscription_id}"
  amount          = each.value
  time_grain      = "Monthly"

  time_period {
    start_date = var.budget_start_date
    end_date   = var.budget_end_date
  }

  notification {
    enabled        = true
    threshold      = 100
    operator       = "GreaterThanOrEqualTo"
    threshold_type = "Actual"
    contact_emails = [var.alert_email]
  }

  notification {
    enabled        = true
    threshold      = 100
    operator       = "GreaterThanOrEqualTo"
    threshold_type = "Forecasted"
    contact_emails = [var.alert_email]
  }
}
