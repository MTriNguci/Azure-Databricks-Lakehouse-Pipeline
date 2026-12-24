output "lake_resource_group_id" {
  description = "Project resource group ID."
  value       = azurerm_resource_group.lake.id
}

output "lake_storage_account_id" {
  description = "Project ADLS Gen2 account ID."
  value       = azurerm_storage_account.lake.id
}

output "lake_dfs_endpoint" {
  description = "ABFSS endpoint of the lake container (used by the Databricks bundle and UC)."
  value       = "abfss://${var.lake_container}@${azurerm_storage_account.lake.name}.dfs.core.windows.net/"
}

output "databricks_workspace_url" {
  description = "Workspace URL (read-only data source; not managed by Terraform)."
  value       = data.azurerm_databricks_workspace.this.workspace_url
}

output "budget_names" {
  description = "Subscription budgets managed by Terraform."
  value       = sort(keys(azurerm_consumption_budget_subscription.monthly))
}
