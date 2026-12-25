# Terraform — project source of truth for the lake and source-simulation services

Terraform manages the lake resources (imported into state; the pre-existing lake is unchanged) and the
source-simulation services added on 2026-12-25: Azure SQL Database with simulated daily CSV snapshots and
Azure Event Hubs carrying dummy stream events.

## What Terraform manages

- Resource group `rg-ecommerce-lakehouse` (southeastasia)
- ADLS Gen2 account `stecommercelake29p4zd` (StorageV2, Standard_LRS, HNS on, TLS 1.2, no public blob
  access, shared key disabled)
- Container `lake`
- RBAC on the lake account:
  - `Storage Blob Data Contributor` for the active eastus workspace access connector
    `unity-catalog-access-connector` in `myMRG` (principal `c967fb48-087b-4e41-a60a-4280eb33d8e3`)
  - `Storage Blob Data Contributor` for the project user (object `82860b1f-1f23-4a93-af1b-554c606d2812`)
- Subscription budgets `ecommerce-monthly-5`, `ecommerce-monthly-10`, `ecommerce-monthly-15`
  (monthly; actual + forecasted 100% alerts to the project email)
- Source-simulation resource group `rg-ecommerce-sources` (eastus)
- Azure SQL logical server `sql-ecom-src-m7k2` (centralus — SQL creation is blocked in eastus,
  southeastasia, westus2 and westeurope for this subscription), database `sqldb-ecommerce`
  (Basic, 2 GB, local storage), TLS 1.2, firewall: Windows Azure IPs + optional `loader_allowed_ip`
- Event Hubs namespace `evh-ecom-src-m7k2` (Basic, 1 TU), hub `events` (2 partitions, 1-day retention),
  authorization rules `producer-send` (Send) and `databricks-listen` (Listen). Basic tier supports only
  the `$Default` consumer group.
- Azure Function producer is **not** deployed: this subscription has App Service Y1/F1 quota 0 in the
  probed regions. `function_app/` remains in the repo for an optional future deployment; the active
  streaming producer is the local script `ingest/eventhub_producer.py`.

SQL password is **never** in `dev.tfvars`; pass it as `TF_VAR_sql_admin_password` (the local
`.env`/`.local/secrets.json` file is gitignored). After apply, `terraform output -json` is used to populate the
Databricks secret scope `ecommerce` (`sql-jdbc-url`, `sql-user`, `sql-password`,
`eventhub-connection-string`, `eventhub-consumer-group`, `eventhub-name`).

## What Terraform does NOT manage (by design)

| Object | Why | How it is referenced |
|---|---|---|
| Databricks workspace `myDatabrickWS-eUS` in `myDatabrickRG` (eastus) | Created through the Azure portal; recreating it would rebuild the managed RG and Unity Catalog wiring | `data.azurerm_databricks_workspace.this` (read-only) |
| Managed RG `myMRG` and everything in it (`unity-catalog-access-connector`, `workers-vnet`, managed storage) | Owned by Azure Databricks; deleting the workspace removes it | access connector only via `access_connector_eastus_principal_id` / `access_connector_principal_id` variables |
| Unity Catalog objects (`ecommerce` catalog, `bronze/silver/gold/ops`, external location, storage credential) | Managed with Databricks CLI (`dev` profile) / bundles | n/a |

## Remote state

Bootstrapped once with Azure CLI (shared key disabled on the state account):

- resource group `rg-tfstate` (southeastasia)
- storage account `sttfstateecomcs4f8r`
- container `tfstate`, key `ecommerce.tfstate`

The backend uses **AAD auth** (`use_azuread_auth = true`), so the signed-in Azure CLI identity needs
`Storage Blob Data Contributor` on the state account (granted). Because the lake account has shared key
disabled, the provider also sets `storage_use_azuread = true` and the user has Storage Queue/Table Data
Contributor on the lake account so the provider can read service properties.

## Usage

`az` is installed but not on the default PATH in this shell, and Terraform's backend/provider auth shells
out to `az`. Prepend it once per shell:

```powershell
$env:PATH = "C:\Program Files\Microsoft SDKs\Azure\CLI2\wbin;$env:PATH"
cd C:\dev\ecommerce-azure-databricks\terraform

terraform init
terraform validate
terraform plan  -var-file dev.tfvars   # note: space, not '='
terraform apply -var-file dev.tfvars
```

The Azure CLI login must be the guest identity that owns the subscription and has blob data access to the
state account (see `../docs/azure-databricks-setup-guide.md` and `knowledge report - in.md` in the docs
folder).

## Import notes (already done)

`dev.tfvars` holds the non-secret IDs. The imports performed on 2026-12-24 were:

```powershell
terraform import -input=false azurerm_resource_group.lake /subscriptions/ae5598ce-e6ce-4210-bbe6-aa6b86213509/resourceGroups/rg-ecommerce-lakehouse
terraform import -input=false azurerm_storage_account.lake /subscriptions/ae5598ce-e6ce-4210-bbe6-aa6b86213509/resourceGroups/rg-ecommerce-lakehouse/providers/Microsoft.Storage/storageAccounts/stecommercelake29p4zd
terraform import -input=false azurerm_storage_container.lake https://stecommercelake29p4zd.blob.core.windows.net/lake
terraform import -input=false azurerm_role_assignment.user_lake /subscriptions/ae5598ce-e6ce-4210-bbe6-aa6b86213509/resourceGroups/rg-ecommerce-lakehouse/providers/Microsoft.Storage/storageAccounts/stecommercelake29p4zd/providers/Microsoft.Authorization/roleAssignments/5034f708-6590-4d1e-87d6-d4c506dc8cb1
terraform import -input=false azurerm_role_assignment.uc_lake_eus /subscriptions/ae5598ce-e6ce-4210-bbe6-aa6b86213509/resourceGroups/rg-ecommerce-lakehouse/providers/Microsoft.Storage/storageAccounts/stecommercelake29p4zd/providers/Microsoft.Authorization/roleAssignments/b0a24f3a-e9fd-497b-b700-bf7669741e12
terraform import -input=false 'azurerm_consumption_budget_subscription.monthly[\"ecommerce-monthly-5\"]'  /subscriptions/ae5598ce-e6ce-4210-bbe6-aa6b86213509/providers/Microsoft.Consumption/budgets/ecommerce-monthly-5
terraform import -input=false 'azurerm_consumption_budget_subscription.monthly[\"ecommerce-monthly-10\"]' /subscriptions/ae5598ce-e6ce-4210-bbe6-aa6b86213509/providers/Microsoft.Consumption/budgets/ecommerce-monthly-10
terraform import -input=false 'azurerm_consumption_budget_subscription.monthly[\"ecommerce-monthly-15\"]' /subscriptions/ae5598ce-e6ce-4210-bbe6-aa6b86213509/providers/Microsoft.Consumption/budgets/ecommerce-monthly-15
```

Notes:

- The `\"` escaping is required for the budget addresses when passing them from Windows PowerShell to
  Terraform.
- Importing the storage account only works with `storage_use_azuread = true` in the provider because
  shared key auth is disabled on the account.
- After the imports, `terraform apply` performed one in-place state normalisation on the storage container
  (`storage_account_name` → `storage_account_id`, provider v4); the next `terraform plan` is clean.

## Checks

```powershell
terraform fmt -check
terraform validate
terraform plan -var-file dev.tfvars   # expect: No changes.
```
