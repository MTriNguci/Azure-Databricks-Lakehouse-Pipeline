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

output "sql_server_fqdn" {
  description = "Azure SQL server fully qualified domain name."
  value       = azurerm_mssql_server.sources.fully_qualified_domain_name
}

output "sql_database_name" {
  value = azurerm_mssql_database.sources.name
}

output "sql_admin_login" {
  value = var.sql_admin_login
}

output "sql_jdbc_url" {
  description = "JDBC URL for Databricks ingestion."
  value       = "jdbc:sqlserver://${azurerm_mssql_server.sources.fully_qualified_domain_name}:1433;databaseName=${azurerm_mssql_database.sources.name};encrypt=true;trustServerCertificate=false;hostNameInCertificate=*.database.windows.net;loginTimeout=30;"
}

output "eventhub_name" {
  value = azurerm_eventhub.events.name
}

output "eventhub_consumer_group" {
  value = "$Default"
}

output "eventhub_producer_connection_string" {
  value     = azurerm_eventhub_authorization_rule.producer.primary_connection_string
  sensitive = true
}

output "eventhub_listener_connection_string" {
  value     = azurerm_eventhub_authorization_rule.listener.primary_connection_string
  sensitive = true
}


