variable "subscription_id" {
  type        = string
  description = "Azure subscription that owns the project resources."
}

variable "sources_location" {
  type        = string
  default     = "eastus"
  description = "Region for the source resource group and Event Hubs namespace."
}

variable "sql_location" {
  type        = string
  default     = "centralus"
  description = "Azure SQL is restricted in eastus/southeastasia/westus2/westeurope; centralus is allowed for this subscription."
}

variable "name_suffix" {
  type        = string
  default     = "m7k2"
  description = "Suffix that makes SQL server, Event Hubs and Function names unique."
}

variable "sql_admin_login" {
  type    = string
  default = "sqladminuser"
}

variable "sql_admin_password" {
  type        = string
  sensitive   = true
  description = "SQL login password; pass via TF_VAR_sql_admin_password, never commit."
}

variable "loader_allowed_ip" {
  type        = string
  default     = ""
  description = "Optional single public IP allowed to run the local snapshot loader."
}

variable "location" {
  type        = string
  default     = "southeastasia"
  description = "Region for the project resource group and lake."
}

variable "lake_resource_group" {
  type    = string
  default = "rg-ecommerce-lakehouse"
}

variable "lake_storage_account" {
  type    = string
  default = "stecommercelake29p4zd"
}

variable "lake_container" {
  type    = string
  default = "lake"
}

variable "access_connector_eastus_principal_id" {
  type        = string
  description = "Principal ID of the eastus workspace Unity Catalog access connector (managed RG myMRG)."
  default     = "c967fb48-087b-4e41-a60a-4280eb33d8e3"
}

variable "user_object_id" {
  type        = string
  description = "Entra ID object ID of the user that also needs blob data access for uploads."
  default     = "82860b1f-1f23-4a93-af1b-554c606d2812"
}

variable "workspace_resource_group" {
  type        = string
  description = "Existing RG that contains the Databricks workspace (read-only data source)."
  default     = "myAzFreeResource"
}

variable "workspace_name" {
  type    = string
  default = "myDatabricksWS"
}

variable "alert_email" {
  type    = string
  default = "mtringuyen2112@gmail.com"
}

variable "budget_start_date" {
  type    = string
  default = "2026-12-01T00:00:00Z"
}

variable "budget_end_date" {
  type    = string
  default = "2029-12-31T23:59:59Z"
}

variable "budgets" {
  type        = map(number)
  description = "Subscription budgets to keep, keyed by budget name."
  default = {
    "ecommerce-monthly-5"  = 5
    "ecommerce-monthly-10" = 10
    "ecommerce-monthly-15" = 15
  }
}
