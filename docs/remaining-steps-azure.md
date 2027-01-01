# Remaining Steps — Azure/Databricks

> Local half **done and verified**. Azure baseline exists: workspace, project lake, budgets, Unity Catalog
> catalog/schemas/external location, and the raw Olist files are uploaded. No pipeline run has happened yet.
> Full instructions: `azure-databricks-setup-guide.md` · design: `azure-databricks-pipeline-plan.html`.

---

## Done on this machine

| Item | State |
|---|---|
| Azure CLI | **2.94.1** installed |
| Databricks CLI | **1.30.0** installed (supports `databricks bundle`) |
| Terraform / gh / Docker | 1.17.2 / 2.106.0 / 28.3.0 |
| VS Code | Databricks + Azure CLI extensions added; **AWS Toolkit removed** |
| AWS CLI | **uninstalled** (no longer on PATH, not in winget) |
| AWS Glue images | deleted from Docker (dev image gone) |
| Repository | `C:\dev\ecommerce-azure-databricks` — 48 tracked files, first commit |
| Local code | Delta Spark 3.5 + delta-spark 3.2, contracts for 6 sources, 5 src jobs, bundle, CI workflows |
| Dev image | `ecommerce-delta-dev:3.5` built (Python 3.10 + JDK 17) |
| Tests | host: 9 passed / 2 skipped · container: **13 passed** |
| Local pipeline | 6 Delta tables written under `data/staging/delta/bronze/` |
| Azure subscription | `Azure subscription 1` (`ae5598ce…`), tenant `mtringuyen2112gmail.onmicrosoft.com`, signed in as Owner |
| Databricks workspace | **`myDatabrickWS-eUS`** in `myDatabrickRG`, **eastus**, sku **premium**, URL `adb-7405609714605191.11.azuredatabricks.net`; Hybrid compute; **No Public IP = No** (managed RG `myMRG`, no NAT gateway). Old southeastasia workspace (`myAzMRG`) was deleted |
| Project lake | `stecommercelake29p4zd` in `rg-ecommerce-lakehouse` — StorageV2, Standard_LRS, HNS on, TLS 1.2, public blob off, shared key off, container `lake`; access connector identity and user both have Storage Blob Data Contributor |
| Budgets | `ecommerce-monthly-5`, `-10`, `-15` (monthly, actual + forecasted alerts to the account email) |
| Databricks account / auth | account `b3edc07a-…`, workspace `7405609714605191`; CLI profiles `dev` (old), **`eus`** (active eastus workspace) and `acc`; guest user has workspace ADMIN + entitlements on the new workspace |
| Unity Catalog | metastore `metastore_azure_eastus` (`9f146502-07a6-4164-a27e-858f355ee548`) assigned to `myDatabrickWS-eUS`; catalog `ecommerce` (storage root `abfss://lake@stecommercelake29p4zd.dfs.core.windows.net/unity_catalog/eastus/ecommerce`); schemas `bronze/silver/gold/ops`; credential `ecommerce_lake` using myMRG access connector (principal `c967fb48-087b-4e41-a60a-4280eb33d8e3`); external location `ecommerce_lake`; external volumes `ecommerce.bronze.raw` (`/raw`) and `ecommerce.bronze.checkpoints` (`/checkpoints`) |
| Raw data | 9 Olist CSVs in `raw/olist/ingest_date=2026-12-23/` and `2026-12-24/`; sample 200 events in `raw/events/2026/12/24/`; job reads through volumes `/Volumes/ecommerce/bronze/raw` |
| Access notes | guest UPN `mtringuyen2112_gmail.com#EXT#@…` is workspace ADMIN with `workspace-access`, `databricks-sql-access`, `allow-cluster-create`, `allow-instance-pool-create`; account-level and workspace ingress policies now allow API |
| Terraform | `terraform/` imports RG, lake, container, Storage Blob Data Contributor grants on the lake (eastus myMRG connector + user), 3 budgets; stale old-connector grant removed; `terraform plan` → **No changes**; workspace is a read-only data source (`myDatabrickRG`/`myDatabrickWS-eUS`) |
| Bundle | `databricks bundle validate` OK; jobs deployed to eastus (`ecommerce_daily`, `ecommerce_maintenance`, `ecommerce_stream_demo`); job clusters use `Standard_D4ds_v6`, `data_security_mode: SINGLE_USER`, single-node tags, `PYTHONPATH=${workspace.file_path}` |
| Pipeline | `ecommerce_daily` run **SUCCESS** 2026-12-24 (bronze → silver → gold) and a **second run SUCCESS** (idempotent); 6 bronze + 6 silver + 2 gold managed Delta tables in catalog `ecommerce` |
| SKU note | southeastasia is unusable for this subscription (all general-purpose SKUs restricted/quota 0); **eastus works with `Standard_D4ds_v6`** (StandardDdsv6Family quota 10). `D4ds_v5`/`D4s_v5` are quota 0 there too |

Reproduce the last two at any time:

```powershell
cd C:\dev\ecommerce-azure-databricks
docker run --rm -v "${PWD}:/workspace" -w /workspace ecommerce-delta-dev:3.5 python -m pytest -q
docker run --rm -v "${PWD}:/workspace" -w /workspace ecommerce-delta-dev:3.5 python scripts/local_run.py
```

The AWS material is still on disk as an archive (`DE_AWS_Project`, `C:\dev\ecommerce-aws-lakehouse`).
Delete both only when you are sure you will not need them.

---

## 1. Dataset (≈30 minutes)

- [ ] Download the Olist archive from <https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce>
      (Kaggle sign-in required).
- [ ] Unzip the 9 CSVs into `data/raw/`.
- [ ] Verify counts: orders 99,441 · items 112,650 · payments 103,886 · customers 99,441 ·
      products 32,951 · sellers 3,095.
- [ ] Run on real data:

```powershell
docker run --rm -v "${PWD}:/workspace" -w /workspace ecommerce-delta-dev:3.5 `
  python scripts/local_run.py --source raw
```

**Done when:** six Delta tables contain the real row counts; no drift lines appear.

## 2. GitHub (≈15 minutes)

- [ ] `gh auth login`.
- [ ] `gh repo create ecommerce-azure-databricks --private --source . --remote origin --push`.
- [ ] `pr-checks` green; protect `main` (require PR + `pr-checks`).

## 3. Azure account and budgets (≈1 hour, $0)

- [x] Sign in; region = `southeastasia` (workspace + lake).
- [x] Budgets at $5 / $10 / $15 with email alerts.
- [x] `az login` → subscription confirmed.
- [x] `Microsoft.Databricks` and `Microsoft.Storage` registered.
- [ ] Note the free-credit and Databricks-trial expiry dates (workspace SKU is `trial`).

## 4. Infrastructure and Unity Catalog (≈2 hours, ≈ $0.10)

- [x] Terraform state storage + `terraform init` (`rg-tfstate` / `sttfstateecomcs4f8r` / `tfstate`);
      `terraform/` now manages RG, lake, container, access connector + user role assignments, 3 budgets —
      imported, `terraform plan` clean. Workspace and access connector remain read-only references
      (portal-created workspace lives in `myAzFreeResource`; access connector is in the Databricks-managed RG).
- [x] Workspace + project RG + ADLS Gen2 with HNS + access-connector role + budgets.
- [x] UC storage credential `ecommerce_lake` + external location `ecommerce_lake` on `abfss://lake@stecommercelake29p4zd.dfs.core.windows.net/`.
- [x] Catalog `ecommerce` + schemas `bronze/silver/gold/ops` (owner: workspace admin).
- [x] Upload CSVs (`az storage fs file upload` with AAD; shared key disabled) to `raw/olist/ingest_date=2026-12-23/`.

**Note:** the 2026-12-23 folder is the current ingest date. The daily job reads
`ingest_date = {{job.start_time.iso_date}}`, so re-upload to the run date if you run on a later day.

**Done when:** `SHOW CATALOGS` lists `ecommerce`; external location READ/WRITE; files under
`raw/olist/ingest_date=…`.

## 5. First cloud runs (≈2 hours, ≈ $1)

- [x] Fill `<workspace-id>` / `<storage>` placeholders — `databricks.yml` points at the eastus workspace and `stecommercelake29p4zd`.
- [x] `databricks auth login` (profile `eus` = active eastus workspace; `dev` remains the old profile) + `databricks bundle validate -t dev` → **Validation OK**.
- [x] `databricks bundle deploy -t dev --profile eus` → 3 jobs created in eastus (fixed: `include: resources/*.yml`,
      dynamic `root_path`, removed `autotermination_minutes` from job clusters, added `ResourceClass: SingleNode`,
      `spark.master: local[*]`, `data_security_mode: SINGLE_USER`, `PYTHONPATH=${workspace.file_path}`).
- [x] First full run **2026-12-24 17:15 UTC** — bronze, silver, gold all **SUCCESS**; cluster `Standard_D4ds_v6`.
      Runtime fixes along the way: `sys.argv` handling, `lib` import under Databricks exec, UC volumes for
      raw/checkpoints, `SINGLE_USER` security mode, removed `overwriteSchema` dynamic-partition conflict,
      create-if-missing tables in silver/gold, removed `spark.stop()` hang.
- [x] Tables created: **6 bronze + 6 silver + 2 gold** managed Delta tables in `ecommerce`
      (`bronze.*_raw`, `silver.*`, `gold.fct_orders`, `gold.agg_sales_daily`). Write logs confirmed; row counts
      and revenue reconciliation not independently queried (no SQL warehouse).
- [x] Run twice → **SUCCESS** both runs (idempotent; MERGE upserts + create-if-missing).
- [ ] Time-travel query check pending (needs a SQL/compute run).

## 6. Schedule and maintenance (≈1 hour, ≈ $0.60/month)

- [x] Schedules unpaused in `resources/jobs.yml` (`pause_status: UNPAUSED`) and deployed — `ecommerce_daily` 02:00 UTC, `ecommerce_maintenance` Sun 03:00 UTC.
- [ ] Failure-email drill (break a task on purpose) not done.
- [x] `ecommerce_maintenance` ran once — `optimize_vacuum` and `drift_audit` both **SUCCESS**.

## 7. Streaming demo (≈1 hour, ≈ $0.50)

- [x] Generated JSONL and uploaded to `raw/events/2026/12/24/` (200 + 100 events); `ecommerce_stream_demo` started.
- [ ] Duplicate `event_id` collapse in Silver not verified (stream demo job only runs bronze events; a silver run would be needed).
- [ ] Optional Event Hubs day: not done (deliberately out of scope).

## 8. CI/CD (≈2 hours, ≈ $0.10)

Blocked on GitHub authentication (`gh auth status` → not logged in); remote exists:
`https://github.com/MTriNguci/Azure-Databricks-Lakehouse-Pipeline.git`.

- [ ] Entra app registration + federated credential for this repo/branch.
- [ ] Databricks service principal + token; grants on schemas.
- [ ] GitHub variables/secrets; enable `deploy.yml`; merge → deploy → smoke.

## 9. Prove and park (≈2 hours)

- [ ] Acceptance checklist (guide B11) green.
- [ ] Breaking-drift drill stops the job; additive drift is accepted with an alert.
- [ ] Backfill a 3-day range; compare Gold before/after.
- [ ] Pause schedules; verify 24 h of storage-only cost.
- [ ] Record the first month's spend next to the $12 estimate.

---

## Decisions before step 3

1. **Region:** `southeastasia` was unusable for compute (no supported CPU SKUs/quota 0) → **moved to `eastus`**
   (`myDatabrickWS-eUS`). Project lake stays in `southeastasia` and is accessed cross-region via UC volumes.
2. **Tier:** new eastus workspace is sku `premium` (account pricing tier PREMIUM), UC enabled automatically.
   No NAT gateway / static public IP in managed RG `myMRG`. Budget alerts remain at $5/$10/$15.
3. **Databricks offering:** Azure workspace — account `b3edc07a-…`, new metastore
   `metastore_azure_eastus` (`9f146502-07a6-4164-a27e-858f355ee548`). The old southeastasia workspace/metastore
   were deleted (old metastore id `3e6e9fe1-…` is historical only).

## What is left, in one sentence

The pipeline is green and scheduled in eastus; what remains is the streaming verification, CI/CD
(needs GitHub login), the drift/backfill drills and a first-month cost review.

## 10. Source simulation + one ETL pipeline (25 Dec 2026)

### Done
- Terraform source-simulation stack in `rg-ecommerce-sources`: resource group eastus, Azure SQL server
  `sql-ecom-src-m7k2` in **centralus** (eastus/southeastasia/westus2/westeurope reject new SQL servers for this
  subscription), database `sqldb-ecommerce` (Basic, 2 GB, local storage), firewall for Azure IPs + loader IP;
  Event Hubs namespace `evh-ecom-src-m7k2` (Basic, 1 TU), hub `events` (2 partitions, 1 day), SAS rules
  `producer-send` (Send) and `databricks-listen` (Listen).
- App Service (Y1/F1) quota is **0** for the subscription, so the Azure Function producer is not deployed;
  `function_app/` stays for a future deployment and the local `ingest/eventhub_producer.py` is the active producer.
- Snapshot loader `ingest/sql_snapshot_loader.py` (pyodbc fast_executemany, no pymssql slowness) loads a coherent
  subset: 3000 orders + their linked order_items/customers/products/payments, split across simulation dates
  2026-12-23/24/25; table `src.ingest_manifest` lists loaded dates. Remove `--limit 3000` for the full dataset.
- Databricks secret scope `ecommerce`: `sql-jdbc-url`, `sql-user`, `sql-password`, `eventhub-connection-string`,
  `eventhub-consumer-group` (`$Default`; Basic tier does not support custom consumer groups), `eventhub-name`.
- `resources/jobs.yml` now has one job **`ecommerce_etl`** (6 tasks; `ingest_sql` was later replaced by `ingest_pipeline`, see section 11: ingest_stream, silver, gold, maintenance, drift_audit); deploying the bundle automatically deleted the old three jobs. Task Maven libraries:
  `com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre8` and `com.microsoft.azure:azure-eventhubs-spark_2.12:2.3.22`.
- Event Hubs connector gotcha: `EventHubsConf.fromOptions` expects the **encrypted** connection string; the task
  calls `spark.sparkContext._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt(connection_string)` before
  passing `eventhubs.connectionString`.
- Code rewritten to PySpark DataFrame/DeltaTable API; no `spark.sql(` in `src/` or `lib/`; DeltaTable
  optimize/vacuum API replaces maintenance SQL; drift audit uses `information_schema.columns` DataFrame.
  21 tests pass in the Spark/Delta container.
- First `ecommerce_etl` run (run id 589426283316344, 2026-12-25): all six tasks SUCCESS. Second idempotency
  run 281852619765579 **SUCCESS**: counts unchanged (silver orders 1000, customers 1000, products 805,
  order_items 1130, payments 1026, events 5; gold fct_orders 1000, agg_sales_daily 150). Schedule
  `ecommerce_etl` is **UNPAUSED** (02:00 UTC daily).
- §04 Architecture in the plan HTML now uses an inline-SVG icon per step with numbered flow, the new Azure SQL /
  Event Hubs sources, one `ecommerce_etl` job and Terraform/secret/cost/GitHub blocks.

### Still to do
- GitHub Actions auth (Entra app + federated credential, Databricks SP/token, repo vars/secrets).
- Optional full-dataset SQL load and backfill/drift/time-travel drills; review actual Azure SQL + Event Hubs cost
  against budgets (Basic SQL + Basic Event Hubs are new recurring charges).

## 11. All Azure SQL raw ingestion moved to a managed ingestion pipeline (27 Dec 2026)

### What changed
- Added `resources/pipelines.yml` with the Lakeflow Connect managed ingestion pipeline
  `ecommerce_raw_ingestion` (pipeline id `46f3d007-c8f9-49bf-990a-826c5b91c585`), `MANAGED_INGESTION`,
  `serverless=true`, `edition=ADVANCED`, `channel=PREVIEW`, catalog `ecommerce`, schema `bronze`.
  (The bundle/API requires catalog+schema in direct publishing mode, even with `ingestion_definition`.)
- It uses UC SQL Server connection `test-sql-connection` (`SQLSERVER`) and reads all five source tables from
  `sqldb-ecommerce.src` into Bronze streaming tables:
  - `orders` → `orders_raw`, primary key `order_id`, cursor `load_ts`
  - `order_items` → `order_items_raw`, primary key `order_id+order_item_id`, cursor `load_ts`
  - `customers` → `customers_raw`, primary key `customer_id`, cursor `load_ts`
  - `products` → `products_raw`, primary key `product_id`, cursor `load_ts`
  - `payments` → `payments_raw`, primary key `order_id+payment_sequential`, cursor `load_ts`
- Replaced the `ecommerce_etl` task `ingest_sql` (PySpark JDBC) with `ingest_pipeline` (`pipeline_task` pointing
  at `${resources.pipelines.ecommerce_raw_ingestion.id}`). The `mssql-jdbc` task library is no longer needed.
- Deleted `src/ingest_azure_sql.py` and `lib/sources.py`. Event Hubs streaming raw ingestion still uses
  `src/ingest_eventhub.py` + `ingest_stream` because it is a streaming source, not a SQL table connector.
- Managed ingestion Bronze tables are `STREAMING_TABLE`s with source columns plus `ingest_date` (date) and
  `load_ts` (timestamp), no `_ingest_ts` / `_record_hash` / `_schema_version`. Added
  `lib/pipeline_transforms.ensure_ingest_metadata`; the equivalent logic is now inside `src/medallion/ecommerce_medallion_pipeline.py` to map
  `load_ts` → `_ingest_ts` and add `_schema_version=1` before existing Silver transforms/MERGE.
- Deleted the old experiment pipeline `test-ingestion-pipeline` (`f4dedb37-...`) and its destination table to
  stop duplicate ingestion/maintenance cost. The shared connection `test-sql-connection` is retained.

### Verification
- Pipeline update `def32ede-1426-4b6a-bc8d-79f2c1316a4c` **COMPLETED**.
- `ecommerce_etl` run `213748436755463` **SUCCESS** on all tasks:
  `ingest_pipeline`, `ingest_stream`, `silver`, `gold`, `maintenance`, `drift_audit`.
- Counts after full managed ingestion (all three simulation dates): Silver `orders=3000`, `customers=3000`,
  `products=2496`, `order_items=3356`, `payments=3152`, `events=5`; Gold `fct_orders=3000`,
  `agg_sales_daily=579`.
- Drift audit wrote 14 events because the managed ingestion tables have extra metadata columns
  (`ingest_date`, `load_ts`) beyond the contracts; these are additive/auto-evolve events, not failures.

### Cost note
- `ecommerce_raw_ingestion` runs on serverless managed ingestion compute and has managed-ingestion maintenance
  charges. `ingest_pipeline` runs as part of the daily `ecommerce_etl` job; the old SQL warehouse experiment is
  not used by this pipeline.

## 12. Silver/Gold moved into Lakeflow pipeline `ecommerce_medallion` (29 Dec 2026)

### What changed
- Added Lakeflow Spark Declarative Pipeline `ecommerce_medallion` (pipeline id
  `d3d7f01a-0fe9-4005-9a9c-00c84b4f7e4f`, type `WORKSPACE`, serverless, catalog `ecommerce`, schema
  `silver`), library `src/medallion/ecommerce_medallion_pipeline.py`.
- The pipeline reads the existing Bronze tables (`ecommerce.bronze.*_raw`: 5 managed-ingestion tables plus
  `events_raw`) and owns 8 materialized views:
  - Silver: `ecommerce.silver.orders`, `customers`, `products`, `order_items`, `payments`, `events`
  - Gold: `ecommerce.gold.fct_orders`, `ecommerce.gold.agg_sales_daily`
- Replaced job tasks `silver` and `gold` with one Workflow task `medallion_pipeline` (`pipeline_task` →
  `${resources.pipelines.ecommerce_medallion.id}`). The job now has 5 tasks:
  `ingest_pipeline`, `ingest_stream`, `medallion_pipeline`, `maintenance`, `drift_audit`.
- Dropped and recreated the old Silver/Gold Delta tables as pipeline-managed materialized views; the old
  the legacy `silver_build.py` / `gold_build.py` scripts were deleted.
- Pipeline graph now shows the medallion transformation flow in one Lakeflow pipeline page:
  Bronze source tables → Silver materialized views → Gold materialized views.
- Limitation: the managed SQL ingestion pipeline (`ecommerce_raw_ingestion`) and Event Hubs stream task
  remain upstream because a managed ingestion pipeline cannot contain custom Silver/Gold code, and Lakeflow
  pipelines on Event Hubs Basic cannot use Kafka (Basic tier has no Kafka endpoint; third-party JVM libs are
  disallowed in pipelines). The `ecommerce_etl` job still orchestrates ingestion then the medallion pipeline.

### Verification
- Pipeline update `7df9f3e4-ad64-4f50-b61a-c112bfe7dd12` **COMPLETED**; pipeline `IDLE`.
- Pipeline flow counts: Silver `orders=3000`, `customers=3000`, `products=2496`, `order_items=3356`,
  `payments=3152`, `events=5`; Gold `fct_orders=3000`, `agg_sales_daily=579`.
- `ecommerce_etl` run `1091518445566558` **SUCCESS** on all 5 tasks:
  `ingest_pipeline`, `ingest_stream`, `medallion_pipeline`, `maintenance`, `drift_audit`.
- Tests 22 passed; ruff clean; bundle validate OK.

