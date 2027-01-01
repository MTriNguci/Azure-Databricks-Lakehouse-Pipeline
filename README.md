# E-commerce Azure Databricks Lakehouse

Batch + streaming e-commerce lakehouse on **Azure SQL Database**, **Azure Event Hubs**, **Azure Data Lake Storage Gen2**
and **Databricks** (Delta Lake, Unity Catalog, Lakeflow pipelines), orchestrated by **Databricks Workflows** and deployed
with **Databricks Asset Bundles**.

## Current architecture

```text
Azure SQL (sqldb-ecommerce)
  └── ecommerce_raw_ingestion (Lakeflow Connect managed ingestion pipeline)
        └── bronze.orders_raw, order_items_raw, customers_raw, products_raw, payments_raw

Azure Event Hubs
  └── ingest_stream (Workflows task)
        └── bronze.events_raw

ecommerce_medallion (Lakeflow Spark Declarative Pipeline)
  └── Bronze sources → Silver materialized views → Gold materialized views

ecommerce_etl (Databricks Workflows job)
  └── ingest_pipeline + ingest_stream → medallion_pipeline → maintenance → drift_audit
      schedule: PAUSED while the project is idle; run manually or unpause when needed
```

## Quick start (no Azure)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt

python -m ruff check .
python -m pytest -q

# full Spark/Delta test suite in the container (JDK 17 + Spark 3.5 + Delta)
docker build -f docker/dev.Dockerfile -t ecommerce-delta-dev:3.5 .
docker run --rm -v "${PWD}:/workspace" -w /workspace ecommerce-delta-dev:3.5 python -m pytest -q
```

## Layout

```text
databricks.yml            bundle definition (host, variables, targets)
resources/jobs.yml        ecommerce_etl Workflows job (orchestration)
resources/pipelines.yml   ecommerce_raw_ingestion + ecommerce_medallion Lakeflow pipelines
src/medallion/            Lakeflow pipeline: Bronze sources → Silver → Gold
src/                      active Workflows task scripts (Event Hubs stream, maintenance, drift audit)
ingest/                   Azure SQL snapshot loader + local Event Hubs producer
lib/                      contracts, schemas, transform helpers, Spark/Delta helpers
contracts/                JSON schema contracts, one per source
tests/                    unit, delta helper and contract tests
docker/dev.Dockerfile     Spark 3.5 + Delta + pytest
terraform/                Azure infrastructure (lake, Azure SQL, Event Hubs, RBAC, budgets)
docs/                     architecture plan, setup guide, remaining steps
```

The old raw-file CSV path (`silver_build.py`, `gold_build.py`, `upload_raw.py`, `event_generator.py`, local raw runner)
has been removed. Silver/Gold are now owned by the `ecommerce_medallion` Lakeflow pipeline.

## Cloud

Current workspace: `adb-7405609714605191.11.azuredatabricks.net`  
Lake: `stecommercelake29p4zd`, container `lake`.

```powershell
databricks bundle validate -t dev --profile eus
databricks bundle deploy -t dev --profile eus
databricks bundle run ecommerce_etl -t dev --profile eus
```

Unity Catalog stores managed Delta tables and volumes under the catalog storage root in the lake account.
Terraform manages the lake, Azure SQL, Event Hubs, RBAC and budgets; Databricks bundles manage jobs and pipelines.

## Cost note

The `ecommerce_etl` schedule is paused while the project is idle. Azure SQL Basic and Event Hubs Basic are baseline
recurring costs; the paid Databricks SQL warehouse is deleted. Run the job manually only when you need a refresh.
