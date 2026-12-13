# Azure Databricks E-commerce Lakehouse — Step-by-Step Setup Guide

> Companion to [`azure-databricks-pipeline-plan.html`](azure-databricks-pipeline-plan.html).
> Start state: Azure free account (or an empty subscription), Windows laptop, nothing built.
> Target: ADLS Gen2 → Databricks (Delta) Bronze/Silver/Gold, Unity Catalog, Workflows, CI/CD —
> **under $16/month** after credits.

---

## How to use this guide

| Part | Needs Azure? | What you get |
|---|---|---|
| **Part A — local** | ❌ no | tooling, VS Code, repo, dataset, contracts, local Spark + Delta tests, CI skeleton, a local end-to-end run |
| **Part B — cloud** | ✅ yes | Azure resources, Unity Catalog, Databricks jobs, schedule, streaming demo, CI/CD, teardown |

Local first is not a formality: Databricks is metered by the minute, so every transform you debug on the
laptop is money and waiting time you do not spend in the workspace.

**Why local tools if the project is Azure?**

| Tool | Needed by Azure? | Why install it |
|---|---|---|
| Azure CLI / Databricks CLI | yes — control plane | create resources, deploy bundles, run jobs |
| Terraform | no | reproducible infrastructure, reviewable plans |
| Python + pytest + ruff | no | catch bugs in seconds, free, before a paid cluster run |
| Docker + Spark/Delta image | no | exact Spark 3.5 + Delta behaviour locally; no host Java install |
| Git / gh | no | versioning and CI/CD |

**Rules:** one region (`southeastasia` or `eastus`); no always-on compute; one daily job cluster; budget
alerts before anything is created.

Time budget: ~30–40 hours across 3–4 weekends. Cost: ~$2–3 to build (credits), then ≈ $10–12/month.

---

# Part A — Local setup (no Azure needed)

## Step A1 — Install the local tooling

```powershell
winget install --id Git.Git -e
winget install --id Microsoft.PowerShell -e
winget install --id Microsoft.VisualStudioCode -e
winget install --id Python.Python.3.10 -e
winget install --id Microsoft.AzureCLI -e
winget install --id Hashicorp.Terraform -e
winget install --id GitHub.cli -e
winget install --id jqlang.jq -e
winget install --id Docker.DockerDesktop -e
```

**Databricks CLI** (v0.2xx): install from the GitHub releases page for Windows, or:

```powershell
winget install --id Databricks.DatabricksCLI -e   # if the package is available in your winget source
```

If winget does not have it, download `databricks_cli_<version>_windows_amd64.zip`, extract
`databricks.exe` to a folder on `PATH` (e.g. `%LOCALAPPDATA%\Databricks`), and verify with
`databricks version`.

You do **not** need Java or Spark on the host — A6 runs Spark 3.5 + Delta in a container, which avoids
the Java-version mismatch that breaks local PySpark (this machine has JDK 23, Spark 3.5 wants 17).

```powershell
git --version
python --version        # 3.10.x
az --version            # azure-cli 2.x
databricks version      # 0.2xx
terraform version       # 1.17.x
docker --version
```

- [ ] All commands resolve in a fresh terminal.

## Step A2 — VS Code

```powershell
code --install-extension ms-python.python
code --install-extension ms-python.vscode-pylance
code --install-extension charliermarsh.ruff
code --install-extension databricks.databricks
code --install-extension ms-azuretools.vscode-azureterraform
code --install-extension hashicorp.terraform
code --install-extension ms-azuretools.vscode-docker
code --install-extension redhat.vscode-yaml
code --install-extension eamodio.gitlens
code --install-extension EditorConfig.EditorConfig
code --install-extension yzhang.markdown-all-in-one
code --install-extension mechatroner.rainbow-csv
```

`.vscode/settings.json`:

```json
{
  "python.defaultInterpreterPath": "${workspaceFolder}/.venv/Scripts/python.exe",
  "python.testing.pytestEnabled": true,
  "python.testing.pytestArgs": ["tests"],
  "editor.formatOnSave": true,
  "[python]": {
    "editor.defaultFormatter": "charliermarsh.ruff",
    "editor.codeActionsOnSave": { "source.organizeImports": "explicit" }
  },
  "files.trimTrailingWhitespace": true,
  "terraform.languageServer.enable": true,
  "yaml.schemas": {
    "https://json.schemastore.org/github-workflow.json": ".github/workflows/*.yml"
  }
}
```

The Databricks extension is optional until B5 (it authenticates to the workspace); everything before
that runs from the terminal.

- [ ] Extensions installed; `code C:\dev\ecommerce-azure-databricks` opens an empty folder.

## Step A3 — Repository scaffold

```powershell
mkdir C:\dev\ecommerce-azure-databricks
cd C:\dev\ecommerce-azure-databricks
git init
New-Item -ItemType Directory -Force -Path `
  .github\workflows, .vscode, docker, lib, src, contracts, tests\unit, tests\contracts, `
  tests\fixtures, scripts, ingest, terraform\modules, resources, data\raw, docs
```

`.gitignore`:

```gitignore
.venv/
__pycache__/
*.py[cod]
.pytest_cache/
.ruff_cache/
data/raw/*
!data/raw/.gitkeep
data/staging/
.terraform/
*.tfstate
*.tfstate.backup
terraform.tfvars
.env
.DS_Store
```

`requirements-dev.txt`:

```text
pyspark==3.5.0
delta-spark==3.2.0
pytest>=8,<9
chispa>=0.9,<1
ruff>=0.5,<1
```

> `delta-spark 3.2.x` is the Delta release for Spark 3.5 — the same pair Databricks Runtime 15.4 uses.
> Keep them pinned together.

```powershell
py -3.10 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements-dev.txt
```

⚠️ The pyspark wheel is ~300 MB; first install takes a few minutes. Spark tests on Windows will be
skipped unless JDK 17 is present — the container in A6 is the reference runner.

- [ ] `.venv` created, imports work: `python -c "import pyspark, delta; print('ok')"`.

## Step A4 — Dataset

1. Download the Olist archive from <https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce>.
2. Unzip the 9 CSVs into `data/raw/`.
3. Verify counts (expected): orders 99,441 · items 112,650 · payments 103,886 · customers 99,441 ·
   products 32,951 · sellers 3,095.

```powershell
(@{
  "olist_orders_dataset.csv"          = 99441
  "olist_order_items_dataset.csv"     = 112650
  "olist_order_payments_dataset.csv"  = 103886
  "olist_customers_dataset.csv"       = 99441
  "olist_products_dataset.csv"        = 32951
  "olist_sellers_dataset.csv"         = 3095
}).GetEnumerator() | ForEach-Object {
  $n = (Get-Content "data/raw/$($_.Key)" | Measure-Object -Line).Lines - 1
  "{0,-40} {1,8} (expected {2})" -f $_.Key, $n, $_.Value
}
```

- [ ] Counts match; `data/raw` is ignored by git.

## Step A5 — Contracts and the local drift check

Create `contracts/orders.json` (then `customers.json`, `products.json`, `order_items.json`,
`payments.json`, `events.json` on the same pattern):

```json
{
  "name": "orders",
  "version": 1,
  "source_file": "olist_orders_dataset.csv",
  "primary_key": ["order_id"],
  "columns": [
    { "name": "order_id", "type": "string", "nullable": false },
    { "name": "customer_id", "type": "string", "nullable": false },
    { "name": "order_status", "type": "string", "nullable": false,
      "enum": ["created","approved","invoiced","processing","shipped","delivered","unavailable","canceled"] },
    { "name": "order_purchase_timestamp", "type": "timestamp", "nullable": false },
    { "name": "order_approved_at", "type": "timestamp", "nullable": true },
    { "name": "order_delivered_carrier_date", "type": "timestamp", "nullable": true },
    { "name": "order_delivered_customer_date", "type": "timestamp", "nullable": true },
    { "name": "order_estimated_delivery_date", "type": "timestamp", "nullable": false }
  ]
}
```

Put the comparison logic in `lib/contracts.py` (load contract, compare header sets, classify type
changes) and test it:

```powershell
python -m pytest tests/contracts -q
```

Drill: rename `order_status` to `status` in a fixture header. The contract test must fail with
`missing=order_status extra=status`. A run must abort **before** writing. Restore with
`git checkout -- tests/fixtures/orders_sample.csv`.

- [ ] Contract tests green; rename drill fails closed; add-column drill passes with a warning.

## Step A6 — Local Spark + Delta in a container

`docker/dev.Dockerfile`:

```dockerfile
FROM python:3.10-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends \
      openjdk-17-jre-headless procps && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PYSPARK_PYTHON=python3

RUN pip install --no-cache-dir \
      pyspark==3.5.0 delta-spark==3.2.0 pytest==8.* chispa==0.12.*

WORKDIR /workspace
```

Build and test:

```powershell
docker build -f docker/dev.Dockerfile -t ecommerce-delta-dev:3.5 .
docker run --rm -v "${PWD}:/workspace" -w /workspace ecommerce-delta-dev:3.5 `
  python -m pytest -q
```

`tests/conftest.py` must create a Delta-enabled session:

```python
import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    builder = (
        SparkSession.builder.master("local[2]").appName("tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()
```

Add at least one Delta test (create table → MERGE twice → row count unchanged) so the container run
proves MERGE semantics, not just CSV parsing.

- [ ] In the container: CSV tests, contract tests and the Delta MERGE test all pass.

## Step A7 — Local end-to-end run

`scripts/local_run.py` reads the fixture CSVs (or `data/raw`), applies the contract check and the same
`lib/transforms`, and writes Delta tables under `data/staging/delta/<table>`.

```powershell
docker run --rm -v "${PWD}:/workspace" -w /workspace ecommerce-delta-dev:3.5 `
  python scripts/local_run.py --source fixtures
```

Expected: contract lines (`orders: no drift`), row counts (3 orders / 2 customers / 2 products), and
`_delta_log/` created under each table path.

```powershell
docker run --rm -v "${PWD}:/workspace" -w /workspace ecommerce-delta-dev:3.5 `
  python scripts/local_run.py --source raw
```

- [ ] Fixture run and real-data run both succeed; breaking drift aborts before the write.

## Step A8 — CI skeleton

`.github/workflows/pr.yml`:

```yaml
name: pr-checks
on: [pull_request, push]
permissions: { contents: read }
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: { python-version: "3.10", cache: pip }
      - uses: actions/setup-java@v4
        with: { distribution: temurin, java-version: "17" }
      - run: pip install -r requirements-dev.txt
      - run: python -m ruff check .
      - run: python -m pytest -q
```

Push:

```powershell
gh auth login
gh repo create ecommerce-azure-databricks --private --source . --remote origin --push
```

- [ ] `pr-checks` green on GitHub.
- [ ] Branch protection on `main` (require `pr-checks`, require PR).

---

# Part B — Azure setup (account required)

From here on every step creates a billable resource. Create the budgets **before** the workspace.

## Step B1 — Account, region, budgets

1. Sign in to <https://portal.azure.com> with the free account.
2. Pick one region: **Southeast Asia** (latency) or **East US** (price). Stay there.
3. **Cost Management + Billing → Budgets** → create a subscription budget:
   - $5, $10, $15 thresholds, alerts at 50/80/100% actual + 100% forecast → your email.
4. Register the providers once:

```powershell
az login
az account show --query "{name:name, id:id}" -o table
az provider register --namespace Microsoft.Databricks --wait
az provider register --namespace Microsoft.Storage --wait
```

- [ ] Budget emails arrive; provider registration is `Registered`.

## Step B2 — Terraform baseline

`terraform/main.tf` (abridged):

```hcl
terraform {
  required_version = ">= 1.10"
  required_providers {
    azurerm = { source = "hashicorp/azurerm", version = "~> 4.0" }
  }
  backend "azurerm" {
    resource_group_name  = "rg-tfstate"
    storage_account_name = "tfstate<unique>"
    container_name       = "tfstate"
    key                  = "ecommerce.tfstate"
  }
}

provider "azurerm" {
  features {}
}

resource "azurerm_resource_group" "main" {
  name     = "rg-ecommerce-lakehouse"
  location = var.location
}

resource "azurerm_storage_account" "lake" {
  name                     = var.storage_name
  resource_group_name      = azurerm_resource_group.main.name
  location                 = azurerm_resource_group.main.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true          # ADLS Gen2
  min_tls_version          = "TLS1_2"
  allow_nested_items_to_be_public = false
}

resource "azurerm_storage_container" "lake" {
  name                  = "lake"
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

resource "azurerm_databricks_access_connector" "uc" {
  name                = "ac-ecommerce-uc"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  identity { type = "SystemAssigned" }
}

resource "azurerm_role_assignment" "uc_storage" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_databricks_access_connector.uc.identity[0].principal_id
}

resource "azurerm_databricks_workspace" "main" {
  name                = "dbw-ecommerce"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  sku                 = "premium"           # required for Unity Catalog
}
```

Bootstrap the state storage once (portal or CLI), then:

```powershell
cd terraform
terraform init
terraform validate
terraform plan -var-file=dev.tfvars
terraform apply -var-file=dev.tfvars
```

Workspace creation takes ~10 minutes.

- [ ] Resource group, ADLS account with HNS, access connector, Premium workspace exist.
- [ ] Role assignment on the storage account is visible.

💰 Cost check: ≈ $0 so far (storage cents).

## Step B3 — Unity Catalog

1. Go to <https://accounts.azuredatabricks.net> → **Unity Catalog** → create a metastore in the same
   region (one per region) and assign the workspace.
2. In the workspace, run as admin:

```sql
CREATE STORAGE CREDENTIAL IF NOT EXISTS lake_cred
  WITH (AZURE_MANAGED_IDENTITY = '<access-connector-resource-id>');

CREATE EXTERNAL LOCATION IF NOT EXISTS lake_ext
  URL 'abfss://lake@<storage>.dfs.core.windows.net/'
  WITH (STORAGE CREDENTIAL lake_cred);

CREATE CATALOG IF NOT EXISTS ecommerce;
CREATE SCHEMA IF NOT EXISTS ecommerce.bronze;
CREATE SCHEMA IF NOT EXISTS ecommerce.silver;
CREATE SCHEMA IF NOT EXISTS ecommerce.gold;
CREATE SCHEMA IF NOT EXISTS ecommerce.ops;

GRANT USE CATALOG ON CATALOG ecommerce TO `account users`;
GRANT USE SCHEMA, SELECT ON SCHEMA ecommerce.gold TO `account users`;
```

- [ ] `SHOW CATALOGS` lists `ecommerce`; external location is `READ/WRITE`.

## Step B4 — Upload the raw data

```powershell
$env:STORAGE = "<storage-account>"
azcopy login
azcopy copy "data/raw/*.csv" `
  "https://$env:STORAGE.blob.core.windows.net/lake/raw/olist/ingest_date=$(Get-Date -Format yyyy-MM-dd)/" `
  --recursive
```

Verify:

```powershell
az storage fs file list --account-name $env:STORAGE --file-system lake `
  --path "raw/olist/ingest_date=$(Get-Date -Format yyyy-MM-dd)" --auth-mode login -o table
```

- [ ] 9 objects under one `ingest_date=` prefix.

## Step B5 — Bundle deploy and the Bronze run

`databricks.yml`:

```yaml
bundle:
  name: ecommerce-azure-databricks

workspace:
  host: https://adb-<workspace-id>.azuredatabricks.net

targets:
  dev:
    default: true
    workspace:
      root_path: /Workspace/Users/<you>/.bundle/${bundle.name}/${bundle.target}
```

`resources/jobs.yml` — one job, one single-node cluster, three dependent tasks (full skeleton in the
plan's appendix). Authenticate and deploy:

```powershell
databricks auth login --host https://adb-<workspace-id>.azuredatabricks.net --profile dev
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run ecommerce_daily -t dev --params start_date=2026-11-28,end_date=2026-11-28
```

Then check:

```sql
SELECT count(*) FROM ecommerce.bronze.orders_raw;       -- 99441
SELECT * FROM ecommerce.bronze.orders_raw LIMIT 5;
```

- [ ] Run succeeded; Bronze table registered in UC; counts match.

💰 Cost check: the first run is ~$0.30–0.50.

## Step B6 — Silver and Gold

Deploy and run the same job after adding the Silver/Gold tasks. Verify:

```sql
SELECT count(*) FROM ecommerce.silver.orders;            -- 99441
SELECT count(*) FROM ecommerce.gold.fct_orders;
SELECT round(sum(payment_value), 2) FROM ecommerce.silver.payments;
SELECT round(sum(revenue), 2)       FROM ecommerce.gold.agg_sales_daily;
```

Run the job **twice**; the Silver count must not change (MERGE idempotency). Test time travel:

```sql
SELECT * FROM ecommerce.gold.fct_orders VERSION AS OF 1 LIMIT 5;
```

- [ ] Rerun idempotent; revenue reconciles; time travel works.

## Step B7 — Schedule and notifications

Unpause the job in `resources/jobs.yml` (`pause_status: UNPAUSED`), redeploy, and confirm:

```powershell
databricks jobs list -o json | jq -r '.[] | "\(.job_id) \(.settings.name) \(.settings.schedule.pause_status)"'
```

- [ ] Daily job scheduled at 02:00 UTC; email notification set on failure.
- [ ] Deliberately break a task → email arrives → revert.

## Step B8 — Weekly maintenance

Add `ecommerce_maintenance` (OPTIMIZE, VACUUM, drift audit) scheduled Sundays 03:00 UTC. Run it once
by hand and check:

```sql
DESCRIBE HISTORY ecommerce.silver.orders LIMIT 5;
```

- [ ] Maintenance green; history bounded; drift events table populated by a synthetic test.

## Step B9 — Streaming demo (Auto Loader)

The generator writes JSONL to `raw/events/YYYY/MM/DD/`:

```powershell
python ingest/event_generator.py --count 500 --out data/staging/events/$(Get-Date -Format yyyy-MM-dd)
azcopy copy "data/staging/events/$(Get-Date -Format yyyy-MM-dd)/*" `
  "https://$env:STORAGE.blob.core.windows.net/lake/raw/events/$(Get-Date -Format yyyy-MM-dd)/" --recursive
```

Run the stream-demo job once (`ecommerce_stream_demo`), confirm events land in Silver and that a
duplicate `event_id` collapses.

**Optional Event Hubs day:** create a Basic namespace (1 TU), run the generator with `--eventhub`,
demo for an hour, then delete the namespace the same day. Leaving it on costs ≈ $11/month.

- [ ] Events ingested; duplicates collapsed; no Event Hubs namespace left running.

## Step B10 — CI/CD

1. **Entra app registration** for GitHub OIDC: create an app, add a federated credential for
   `repo:<owner>/<repo>:ref:refs/heads/main`, assign it `Contributor` on the resource group.
2. **Databricks service principal**: create it in the account console, add it to the workspace, grant
   `USE CATALOG`/`USE SCHEMA` and `MODIFY` on the schemas, and generate a token (or OAuth secret).
3. GitHub repository **variables**: `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID`,
   `DATABRICKS_HOST`. **Secret**: `DATABRICKS_TOKEN`.
4. Add `.github/workflows/deploy.yml` (OIDC login → `databricks bundle deploy -t dev` → smoke run).
5. Enable branch protection on `main`.

- [ ] A merge to `main` deploys the bundle; smoke run passes; reverting restores the previous version.

## Step B11 — Acceptance, cost cap, teardown

Checklist:

- [ ] Bronze/Silver/Gold counts reconcile and reruns are idempotent.
- [ ] Breaking schema drift stops the job; additive drift is accepted with an alert.
- [ ] Backfill of a 3-day range reproduces Gold (compare `VERSION AS OF`).
- [ ] Maintenance runs weekly; snapshots/history bounded.
- [ ] Monthly cost is ≤ $16; budget alerts in place.

Pause:

```powershell
databricks jobs list -o json | jq -r '.[] | "\(.job_id) \(.settings.name)"'
databricks jobs update --job-id <id> --json '{"schedule": {"pause_status": "PAUSED"}}'
```

Delete everything:

```powershell
az group delete --name rg-ecommerce-lakehouse --yes --no-wait
```

- [ ] Schedules paused (or resource group deleted); the repo and docs remain.

---

## Cost map by phase

| Phase | Cost |
|---|---|
| A (local) | $0 |
| B1–B2 baseline | ≈ $0 |
| B3–B5 first runs | $0.30–0.60 |
| B6–B8 daily/weekly | ≈ $0.60 |
| B9 streaming demo | ≈ $0.50 |
| B10–B11 CI/CD + drills | ≈ $0.30 |
| Steady state | ≈ $10–12/month |

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `Permission denied` on `abfss://` | External location missing or access connector lacks the storage role | Check role assignment + `LIST EXTERNAL LOCATIONS` |
| `TABLE_OR_VIEW_NOT_FOUND` | Wrong catalog/schema in the bundle target | `SHOW CATALOGS`, check `databricks.yml` |
| Bundle deploy 403 | Token expired / service principal not in workspace | Regenerate token; add SP to workspace |
| Job fails instantly: cluster quota | Region quota for the VM family | Request quota or pick another node type |
| `DELTA` protocol error | Local delta-spark version mismatch | Keep Spark 3.5 + delta-spark 3.2 pinned |
| `VACUUM` fails | Retention shorter than time-travel use | Keep `RETAIN 168 HOURS` |
| Cost climbing | All-purpose cluster left on / Event Hubs live | Terminate cluster; delete namespace; check budgets |

## What is different from the AWS version

S3 → ADLS Gen2; Glue → Databricks; Glue Catalog → Unity Catalog; Iceberg → Delta (UniForm optional);
Kinesis/Firehose → Auto Loader; Step Functions/Scheduler → Workflows; CloudWatch/Budgets →
notifications + Azure Cost Management; IAM → Entra ID + UC grants; Terraform/CDK → Terraform + Bundles.
