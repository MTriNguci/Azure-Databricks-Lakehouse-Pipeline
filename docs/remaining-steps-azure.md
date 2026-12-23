# Remaining Steps — Azure/Databricks

> Local half **done and verified**. Azure baseline exists: workspace, project lake, budgets. Dataset has
> not been downloaded, and there are no Unity Catalog objects or runs yet.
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

- [ ] Terraform state storage + `terraform init` (workspace, RG, lake, access-connector role were created
      with Azure CLI instead; reconcile/import later or keep Terraform for the remaining resources).
- [x] Workspace + project RG + ADLS Gen2 with HNS + access-connector role + budgets.
- [ ] UC storage credential + external location on `abfss://lake@stecommercelake29p4zd.dfs.core.windows.net/`.
- [ ] Catalog `ecommerce` + schemas `bronze/silver/gold/ops` + grants.
- [ ] Upload CSVs with azcopy (AAD login; shared key is disabled).

**Done when:** `SHOW CATALOGS` lists `ecommerce`; external location READ/WRITE; files under
`raw/olist/ingest_date=…`.

## 5. First cloud runs (≈2 hours, ≈ $1)

- [x] Fill `<workspace-id>` / `<storage>` placeholders — `databricks.yml` points at the workspace and `stecommercelake29p4zd`.
- [ ] `databricks auth login` + `databricks bundle deploy -t dev`.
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
2. **Tier:** workspace is currently the **trial** SKU. Unity Catalog needs Premium features — confirm the
   trial includes them and what happens after the 14 days.
3. **Databricks offering:** Azure workspace — chosen and built.

## What is left, in one sentence

Download the data, push the repo, wire Unity Catalog to the lake, deploy the bundle, run and schedule
it, then prove idempotency, drift and cost before pausing it.
