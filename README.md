# E-commerce Azure Databricks Lakehouse

Batch + incremental e-commerce pipeline on **Azure Data Lake Storage Gen2** and **Databricks**
(Spark 3.5, Delta Lake, Unity Catalog), orchestrated by **Databricks Workflows** and deployed with
**Databricks Asset Bundles** from GitHub Actions.

Local-first: lint, contract tests, Delta MERGE tests and an end-to-end local run all work before any
Azure resource exists.

## Quick start (no Azure)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt

python -m ruff check .
python -m pytest -q          # Spark tests skip on Windows unless JDK 17 is present

# full suite + local pipeline in the container (JDK 17 + Spark 3.5 + Delta)
docker build -f docker/dev.Dockerfile -t ecommerce-delta-dev:3.5 .
docker run --rm -v "${PWD}:/workspace" -w /workspace ecommerce-delta-dev:3.5 python -m pytest -q
docker run --rm -v "${PWD}:/workspace" -w /workspace ecommerce-delta-dev:3.5 python scripts/local_run.py
```

## Layout

```
databricks.yml            bundle definition (host, variables, targets)
resources/jobs.yml        daily, maintenance and stream-demo jobs
src/                      PySpark entry points (bronze, silver, gold, maintenance, drift)
lib/                      transforms, contracts, schemas, spark helper
contracts/                JSON schema contracts, one per source
tests/                    unit, delta-merge and contract tests
docker/dev.Dockerfile     Spark 3.5 + Delta + pytest
ingest/                   azcopy uploader + event generator
terraform/                Azure infrastructure (Part B)
docs/                     plan, setup guide, remaining steps
```

## Cloud

Follow `docs/azure-databricks-setup-guide.md` (Part B). The bundle host and variables are filled in for
the current workspace (`adb-7405617341794777.17.azuredatabricks.net`) and lake (`stecommercelake29p4zd`,
container `lake`).

## Cost

One daily job, one single-node cluster, ~19 minutes: ≈ $10–12/month after credits. See the plan's
cost section before adding any always-on service.
