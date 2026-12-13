# Remaining Steps — Azure/Databricks conversion

> State: the Azure **plan and setup guide are written**, but no Azure resource exists and the code
> repository is still the AWS one (`C:\dev\ecommerce-aws-lakehouse`).
> Full instructions: `azure-databricks-setup-guide.md` and `azure-databricks-pipeline-plan.html`.

---

## 0. Sanity check the new tooling (5 minutes)

```powershell
az --version
databricks version
terraform version
gh --version
docker --version
```

- [ ] All resolve in a fresh terminal (the winget installs from the AWS phase may need a new shell).

---

## 1. Port the repository (≈1 day, no Azure needed)

Create `C:\dev\ecommerce-azure-databricks` and carry over what is platform-neutral.

### 1.1 Reuse unchanged

- [ ] `lib/transforms.py`, `lib/contracts.py`, `lib/schemas.py` (pure Spark + Python).
- [ ] `contracts/*.json` — add `order_items`, `payments`, `events` (only 3 exist today).
- [ ] `tests/` — unit + contract tests; fixtures.
- [ ] `ruff.toml`, `.gitignore`, `.editorconfig`.

### 1.2 Replace

- [ ] `ingest/upload_raw.py`: boto3 → azcopy/`az storage fs upload` wrapper (keep `--dry-run`).
- [ ] `jobs/bronze_batch.py` (Glue) → `src/bronze_ingest.py` (Spark + Auto Loader/CSV, Delta).
- [ ] `tests/conftest.py`: enable Delta (`delta-spark`, catalog extension).
- [ ] `requirements-dev.txt`: `pyspark==3.5.0`, `delta-spark==3.2.0` (drop boto3).
- [ ] `docker/dev.Dockerfile`: Python 3.10 + JDK 17 + Spark 3.5 + Delta + pytest (replace the Glue image).
- [ ] `.vscode/tasks.json`, `scripts/dev.ps1`: new image and tasks.
- [ ] `README.md`: Azure flow.

### 1.3 Add

- [ ] `databricks.yml` + `resources/jobs.yml` (daily, maintenance, stream-demo, backfill).
- [ ] `src/silver_build.py`, `src/gold_build.py`, `src/maintenance.py`, `src/drift_audit.py`.
- [ ] `.github/workflows/pr.yml` (pytest in CI with Java 17) and `deploy.yml` (OIDC + bundle).
- [ ] `scripts/local_run.py` writing Delta to `data/staging/delta/`.

**Done when:** `docker build` + `pytest` pass locally, including a Delta MERGE idempotency test;
`databricks bundle validate` parses the bundle (auth optional for syntax checks).

---

## 2. Dataset (30 minutes)

- [ ] Kaggle Olist archive unzipped into `data/raw/` (9 CSVs).
- [ ] Expected counts: orders 99,441 · items 112,650 · payments 103,886 · customers 99,441 ·
      products 32,951 · sellers 3,095.
- [ ] Local run on real data writes Delta tables and matches counts.

---

## 3. GitHub (15 minutes)

- [ ] `gh auth login`.
- [ ] `gh repo create ecommerce-azure-databricks --private --source . --remote origin --push`.
- [ ] `pr-checks` green; branch protection on `main`.

---

## 4. Azure account (≈1 hour, ≈ $0)

- [ ] Sign in; choose region (`southeastasia` or `eastus`).
- [ ] Budgets at $5 / $10 / $15 with email alerts (before creating anything).
- [ ] Register providers: `Microsoft.Databricks`, `Microsoft.Storage`.
- [ ] `az login`, confirm subscription id.
- [ ] Note the Azure free-credit expiry date and the Databricks trial expiry.

**Done when:** budget emails arrive and `az account show` is the right subscription.

---

## 5. Infrastructure (≈2 hours, ≈ $0.10)

- [ ] Terraform state storage (one-time) + `terraform init`.
- [ ] Apply: resource group, ADLS Gen2 (`hns_enabled`), access connector + role, Premium workspace.
- [ ] Create UC metastore, assign workspace, storage credential, external location.
- [ ] Create catalog `ecommerce` + schemas `bronze/silver/gold/ops` and grants.
- [ ] Upload raw CSVs with azcopy.

**Done when:** `SHOW CATALOGS` lists `ecommerce`, the external location is READ/WRITE, and the files
are visible under `raw/olist/ingest_date=…`.

---

## 6. First runs (≈2 hours, ≈ $1)

- [ ] `databricks bundle deploy -t dev`.
- [ ] Bronze run → counts in `ecommerce.bronze.orders_raw`.
- [ ] Silver + Gold run → revenue reconciles.
- [ ] Run twice → Silver count unchanged (MERGE idempotency).
- [ ] Time travel query (`VERSION AS OF`).

---

## 7. Schedule and maintenance (≈1 hour, ≈ $0.60/month)

- [ ] Unpause `ecommerce_daily` (02:00 UTC), set failure email.
- [ ] Break a task on purpose → email arrives → revert.
- [ ] Add `ecommerce_maintenance` (OPTIMIZE, VACUUM, drift audit) Sundays 03:00 UTC; run once.
- [ ] Run the drift drill in the cloud: rename a landing column, confirm the job stops and
      `ecommerce.ops.schema_drift_events` gets a row.

---

## 8. Streaming demo (≈1 hour, ≈ $0.50)

- [ ] Generator writes JSONL to `raw/events/…`; Auto Loader task ingests it.
- [ ] Duplicate `event_id` collapses in Silver.
- [ ] Optional: Event Hubs Basic for one demo hour, then delete the namespace the same day.

---

## 9. CI/CD (≈2 hours, ≈ $0.10)

- [ ] Entra app registration + federated credential for this repo/branch.
- [ ] Databricks service principal + token; grants on schemas.
- [ ] GitHub variables/secrets; enable `deploy.yml`.
- [ ] Merge → deploy → smoke run; revert → previous bundle.

---

## 10. Prove it and park it (≈2 hours)

- [ ] Acceptance checklist in the guide (B11) all green.
- [ ] Backfill a 3-day range; compare Gold before/after.
- [ ] Pause all schedules; confirm 24 h of storage-only cost.
- [ ] Record actual monthly spend next to the $12 estimate.
- [ ] Decide: keep the workspace, or `az group delete` and rebuild from Terraform.

---

## Decisions to make before step 4

1. **Region:** Southeast Asia (latency) vs East US (price). Changing later means rebuilding.
2. **Tier:** Premium for Unity Catalog (recommended), or Standard + Hive metastore if Premium proves
   too expensive — you would lose grants/lineage.
3. **Databricks offering:** Azure workspace (this guide) vs Databricks Free Edition. Free Edition has
   no Azure resource group; if you use it, skip Terraform/storage steps and use UC managed storage.

## What remains, in one sentence

Port the repo to Spark 3.5 + Delta and a bundle, upload the data, create the Azure baseline + Unity
Catalog, deploy and run the job, schedule it, then prove idempotency, drift and cost before pausing it.
