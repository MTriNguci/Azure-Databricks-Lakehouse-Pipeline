# Remaining Steps — Azure/Databricks

> The local half is **done and verified**. Nothing in Azure has been created yet, and the dataset has
> not been downloaded.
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

- [ ] Sign in; pick one region (`southeastasia` or `eastus`).
- [ ] Budgets at $5 / $10 / $15 with email alerts **before** creating resources.
- [ ] `az login` → confirm subscription.
- [ ] Register `Microsoft.Databricks` and `Microsoft.Storage`.
- [ ] Note the free-credit and Databricks-trial expiry dates.

## 4. Infrastructure and Unity Catalog (≈2 hours, ≈ $0.10)

- [ ] Terraform state storage + `terraform init`.
- [ ] Apply: RG, ADLS Gen2 with HNS, access connector + role, Premium workspace.
- [ ] UC metastore, workspace assignment, storage credential, external location.
- [ ] Catalog `ecommerce` + schemas `bronze/silver/gold/ops` + grants.
- [ ] Upload CSVs with azcopy.

**Done when:** `SHOW CATALOGS` lists `ecommerce`; external location READ/WRITE; files under
`raw/olist/ingest_date=…`.

## 5. First cloud runs (≈2 hours, ≈ $1)

- [ ] Fill `<workspace-id>` / `<storage>` placeholders in `databricks.yml` and `resources/jobs.yml`.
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

1. **Region:** Southeast Asia (latency) vs East US (price) — changing later means rebuilding.
2. **Tier:** Premium for Unity Catalog (recommended) vs Standard + Hive metastore.
3. **Databricks offering:** Azure workspace (this guide) vs Databricks Free Edition (no resource group;
   skip Terraform/storage and use UC managed storage).

## What is left, in one sentence

Download the data, push the repo, create the Azure baseline + Unity Catalog, deploy the bundle, run and
schedule it, then prove idempotency, drift and cost before pausing it.
