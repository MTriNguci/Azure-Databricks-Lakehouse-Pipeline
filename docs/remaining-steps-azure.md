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
| Databricks workspace | `myDatabricksWS` in `myAzFreeResource`, Southeast Asia, **trial** SKU, URL `adb-7405617341794777.17.azuredatabricks.net`; SCC on, managed VNet (no customer VNet), managed RG `myAzMRG` |
| Project lake | `stecommercelake29p4zd` in `rg-ecommerce-lakehouse` — StorageV2, Standard_LRS, HNS on, TLS 1.2, public blob off, shared key off, container `lake`; access connector identity and user both have Storage Blob Data Contributor |
| Budgets | `ecommerce-monthly-5`, `-10`, `-15` (monthly, actual + forecasted alerts to the account email) |
| Databricks account / auth | account `b3edc07a-…`, workspace 7405617341794777, **PREMIUM** tier in the account API; CLI profiles `dev` (workspace OAuth) and `acc` (account OAuth); `databricks bundle validate` OK |
| Unity Catalog | metastore `metastore_azure_southeastasia` (`3e6e9fe1-0677-4e49-be97-cd601426e4f7`) assigned to `myDatabricksWS`; catalog `ecommerce` (storage root `abfss://lake@stecommercelake29p4zd.dfs.core.windows.net/unity_catalog/ecommerce`); schemas `bronze`, `silver`, `gold`, `ops`; credential `ecommerce_lake` (access connector `unity-catalog-access-connector`) and external location `ecommerce_lake` |
| Raw data | 9 Olist CSVs in `abfss://lake@stecommercelake29p4zd.dfs.core.windows.net/raw/olist/ingest_date=2026-12-23/` |
| Access notes | guest UPN `mtringuyen2112_gmail.com#EXT#@mtringuyen2112gmail.onmicrosoft.com` has workspace ADMIN; account API required assigning that principal to the workspace; Databricks workspace ingress policy allows API access |
| Terraform | `terraform/` added — remote state in `rg-tfstate`/`sttfstateecomcs4f8r`/`tfstate` (AAD auth); imports done for RG, lake, container, 2 role assignments, 3 budgets; `terraform plan` → **No changes** |
| Bundle | `databricks bundle validate` OK; `databricks bundle deploy -t dev` created jobs `ecommerce_daily`, `ecommerce_maintenance`, `ecommerce_stream_demo`; files synced to the guest user's bundle path |
| Cluster SKU blocker | Southeast Asia has **no available Databricks-supported CPU VM SKU** for this subscription: DS3_v2, D3_v2, D4s_v3, D4s_v6 → Azure `SkuNotAvailable`; D4s_v5, E4s_v5 → quota 0 (`standardDSv5Family`, `standardESv5Family`); only GPU `NC4as_T4_v3`/`NC8as_T4_v3` are unrestricted but their quota is 0. `eastus` has plenty of available SKUs (e.g. D4ads_v5, D4ds_v6) |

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

- [x] Fill `<workspace-id>` / `<storage>` placeholders — `databricks.yml` points at the workspace and `stecommercelake29p4zd`.
- [x] `databricks auth login` (profile `dev`, workspace OAuth) + `databricks bundle validate -t dev` → **Validation OK**.
- [x] `databricks bundle deploy -t dev` → 3 jobs created (fixed: `include: resources/*.yml`, dynamic
      `root_path`, removed `autotermination_minutes` from job clusters, added `ResourceClass: SingleNode` tag,
      `spark.master: local[*]`).
- [ ] First Bronze run — **blocked on cluster VM SKU** (see done table): Azure blocks all supported CPU SKUs in
      southeastasia for this subscription. Options: recreate workspace in a region with capacity (`eastus`),
      request a quota/SKU change, or use serverless compute.
- [ ] Bronze run → counts; Silver + Gold → revenue reconciles.
- [ ] Run twice → idempotent; time travel query works.

## 6. Schedule and maintenance (≈1 hour, ≈ $0.60/month)

- [ ] Unpause `ecommerce_daily`, confirm failure email by breaking a task.
- [ ] Run `ecommerce_maintenance` once; confirm drift audit and bounded history.

## 7. Streaming demo (≈1 hour, ≈ $0.50)

- [ ] Generate JSONL, upload to `raw/events/`, run `ecommerce_stream_demo`.
- [ ] Duplicate `event_id` collapses in Silver.
- [ ] Optional Event Hubs day: create, demo, delete the namespace the same day.

## 8. CI/CD (≈2 hours, ≈ $0.10)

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

1. **Region:** `southeastasia` — chosen and built.
2. **Tier:** the Azure resource is the **trial** SKU, but the Databricks account API reports pricing tier
   **PREMIUM**; Unity Catalog is enabled and assigned. Confirm what happens to the trial/Premium tier and
   NAT-gateway billing after the 14 days.
3. **Databricks offering:** Azure workspace — chosen and built. Account `b3edc07a-…`, metastore
   `3e6e9fe1-0677-4e49-be97-cd601426e4f7` (region southeastasia).

## What is left, in one sentence

Push the repo, deploy the bundle, run and schedule it, then prove idempotency, drift and cost before
pausing it.
