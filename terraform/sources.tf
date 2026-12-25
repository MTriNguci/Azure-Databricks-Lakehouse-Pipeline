# Source-simulation services: Azure SQL Database (daily CSV snapshots) and
# Event Hubs (dummy stream). The streaming producer runs locally because this
# subscription has App Service (Y1/F1) quota 0; see ingest/eventhub_producer.py.

resource "azurerm_resource_group" "sources" {
  name     = "rg-ecommerce-sources"
  location = var.sources_location
}

# ---- Azure SQL Database: schema `src` is created by ingest/sql_snapshot_loader.py ----

resource "azurerm_mssql_server" "sources" {
  name                          = "sql-ecom-src-${var.name_suffix}"
  resource_group_name           = azurerm_resource_group.sources.name
  location                      = var.sql_location
  version                       = "12.0"
  administrator_login           = var.sql_admin_login
  administrator_login_password  = var.sql_admin_password
  minimum_tls_version           = "1.2"
  public_network_access_enabled = true
}

resource "azurerm_mssql_database" "sources" {
  name                 = "sqldb-ecommerce"
  server_id            = azurerm_mssql_server.sources.id
  collation            = "SQL_Latin1_General_CP1_CI_AS"
  sku_name             = "Basic"
  max_size_gb          = 2
  zone_redundant       = false
  storage_account_type = "Local"
}

resource "azurerm_mssql_firewall_rule" "azure_services" {
  name             = "AllowAllWindowsAzureIps"
  server_id        = azurerm_mssql_server.sources.id
  start_ip_address = "0.0.0.0"
  end_ip_address   = "0.0.0.0"
}

resource "azurerm_mssql_firewall_rule" "loader_ip" {
  count            = var.loader_allowed_ip != "" ? 1 : 0
  name             = "snapshot-loader"
  server_id        = azurerm_mssql_server.sources.id
  start_ip_address = var.loader_allowed_ip
  end_ip_address   = var.loader_allowed_ip
}

# ---- Event Hubs: streaming source for dummy events ----
# Basic tier supports only the default consumer group ($Default).

resource "azurerm_eventhub_namespace" "sources" {
  name                = "evh-ecom-src-${var.name_suffix}"
  location            = azurerm_resource_group.sources.location
  resource_group_name = azurerm_resource_group.sources.name
  sku                 = "Basic"
  capacity            = 1
}

resource "azurerm_eventhub" "events" {
  name              = "events"
  namespace_id      = azurerm_eventhub_namespace.sources.id
  partition_count   = 2
  message_retention = 1
}

resource "azurerm_eventhub_authorization_rule" "producer" {
  name                = "producer-send"
  namespace_name      = azurerm_eventhub_namespace.sources.name
  eventhub_name       = azurerm_eventhub.events.name
  resource_group_name = azurerm_resource_group.sources.name
  listen              = false
  send                = true
  manage              = false
}

resource "azurerm_eventhub_authorization_rule" "listener" {
  name                = "databricks-listen"
  namespace_name      = azurerm_eventhub_namespace.sources.name
  eventhub_name       = azurerm_eventhub.events.name
  resource_group_name = azurerm_resource_group.sources.name
  listen              = true
  send                = false
  manage              = false
}
