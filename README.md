# Retail Data Platform: End-to-End ETL/ELT Pipeline

A working data platform for a simulated mid-sized retail and distribution company. It pulls data from
six source systems, lands it in a PostgreSQL warehouse, cleans and models it with dbt into a star schema
(with SCD Type 2 history), orchestrates everything with Airflow, checks data quality after every load,
and feeds a five-page dashboard.

**[Live dashboard](https://dushyanttvaishnaw-cell.github.io/retail-data-platform/)** (opens in any browser, nothing to install)

> **All business data is simulated.** Customers, orders, products, inventory, suppliers, purchase orders
> and shipments come from a seeded generator (`sources/generator/`). The pipeline runs, test results,
> data quality results and benchmark timings in this repository are real measurements from running it.

![CI](https://github.com/dushyanttvaishnaw-cell/retail-data-platform/actions/workflows/ci.yml/badge.svg)

## What it does

| Stage | What happens | Where |
|---|---|---|
| Sources | Sales API (Flask, paginated, rate-limited, can inject HTTP 500s), CRM database, inventory CSVs from 6 warehouses, ERP Excel (suppliers, purchase orders), product CSV + price-update Excel, carrier JSON (UPS, FedEx, USPS) | `sources/` |
| Ingestion | Incremental loads using watermarks (API, CRM) and file hashes (file drops); retries with backoff, rate-limit handling, source health checks, ingestion logs, failure tracking, quarantine, alerts | `extraction/`, `ingestion/` |
| Raw layer | Append-only, every version of every record kept, with batch id, source and load time | `warehouse/ddl/` |
| Transformations (dbt) | Cleaning, date and code standardisation, deduplication, identity resolution (duplicate CRM customers, e-commerce ids, ERP item codes), business rules, quarantine of rejected rows | `dbt/models/staging`, `intermediate`, `quarantine` |
| Star schema | 4 facts (sales, inventory, purchase orders, shipments) and 5 dimensions, SCD2 on customer and product, surrogate/primary/foreign keys and indexes, incremental facts | `dbt/models/marts` |
| Orchestration | 5 Airflow DAGs chained by Datasets: ingestion, validation, transformation, warehouse load, reporting refresh. Retries, alert callbacks, backfill parameters | `airflow/dags/` |
| Data quality | 23 checks after every load, report per run, quarantine for rejected rows, 63 dbt tests | `quality_checks/`, `reports/dq/` |
| Monitoring | Run history, throughput, rejected-record rate, API calls and retries, source health, freshness, alerts | `monitoring/`, `reports/monitoring/` |
| Dashboard | Executive, Sales, Inventory, Supply Chain, Pipeline Monitoring | `dashboards/site/` (HTML), `dashboards/powerbi/` (optional) |

Architecture diagrams, the star schema and the DAG chain are in
[documentation/architecture.md](documentation/architecture.md).

## Data volumes (simulated)

| Entity | Generated | In the warehouse after both loads |
|---|---|---|
| Sales order lines | 50,000 (20,134 orders) | 49,756 in `fact_sales` (the rest quarantined) |
| Customers | 10,040 CRM records (40 duplicate people) | 10,765 customer versions in `dim_customer` (SCD2) |
| Products | 5,000 | 5,600 product versions in `dim_product` (600 June price changes) |
| Inventory records | 20,200 | 19,760 in `fact_inventory` |
| Purchase orders | 5,000 | 4,985 in `fact_purchase_orders` |
| Shipments | 10,302 | 10,222 in `fact_shipments` |

Data arrives in two drops to exercise incremental loading: drop 1 covers January 2025 to May 2026;
drop 2 is June 2026 plus 250 late-arriving May orders, 400 status changes to old orders, 800 customer
changes and 600 price changes.

Deliberate problems in the data, every one counted in `data/sample/manifest.json` and caught by the
pipeline: missing values, duplicate records, six date formats, invalid ids, unknown SKUs, negative
stock, future order dates, orders with no primary key, orphan shipments, inconsistent casing and codes,
changing prices and late-arriving data.

## Results from the last full run

From `scripts/full_demo.sh`, which starts from an empty warehouse and runs everything through Airflow:

* **10 DAG runs succeeded**; 1 run failed on purpose (the sales API was taken down), alerted, and the next
  run recovered exactly the missing data. The recovery run met 30% random HTTP 500s; both failed calls
  were retried and logged.
* **Data quality:** 17 of 23 checks pass, 0 errors. The 6 warnings are the injected problems being caught
  (e.g. 180 negative stock rows, 30 future-dated orders, 300 duplicate API documents). 737 records
  (1.29% of raw records) were quarantined with a reason.
* **Tests:** 26 pytest tests pass (unit + integration, including failure/recovery and "incremental build
  equals full rebuild"), plus every dbt test. See `reports/tests/`.

Selected benchmarks (all in [benchmarks/results.md](benchmarks/results.md), median of repeated runs):

| What changed | Before | After |
|---|---|---|
| Raw load method (18.8K documents) | row-by-row INSERT 1.98 s | COPY 0.26 s |
| Single-order lookup on `fact_sales` | no index 5.2 ms | indexed 0.05 ms |
| Dashboard query, revenue by month x category | star schema 51.2 ms | reporting table 0.64 ms |
| Rebuilding two facts | staging as views 32.4 s | staging as tables 2.8 s |
| `fact_shipments` after drop 2 | full refresh 3.45 s | incremental 0.38 s |
| Full sales API pull at 20 requests/s | 100-row pages 9.45 s | 1000-row pages 0.67 s |

Not everything that looks like an optimisation is one: vectorized pandas date matching was 2.7x
*slower* than a row-wise version here, so it was not used. See
[documentation/technical_challenges.md](documentation/technical_challenges.md) for this and 16 other
problems hit while building, with the fix for each.

## Run it

**Nothing needs to be installed to see it working:** GitHub Actions runs the full pipeline on every push
(PostgreSQL service, all five DAGs twice, the failure/recovery demo and all tests). Open the
[Actions tab](https://github.com/dushyanttvaishnaw-cell/retail-data-platform/actions) to see the logs, or
download the `pipeline-reports` artifact.

To run it yourself with Docker:

```bash
cp .env.example .env
docker compose up -d            # Postgres, sales API, Airflow (http://localhost:8080, admin/admin)
docker compose exec airflow-scheduler bash -c "python -m sources.generator.generate && python -m sources.publish --drop 1"
# then trigger retail_ingestion in the Airflow UI; the other four DAGs follow automatically
```

Without Docker (Python 3.11, PostgreSQL 16):

```bash
psql -U postgres -f warehouse/ddl/00_bootstrap.sql
pip install -r requirements-airflow.txt -c https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt
python -m venv .dbt-venv && .dbt-venv/bin/pip install -r requirements-dbt.txt
export DBT_BIN=$PWD/.dbt-venv/bin/dbt
bash scripts/full_demo.sh       # whole pipeline + tests, about 6 minutes
python -m benchmarks.run_benchmarks
```

Note: the Docker files are validated (`docker compose config`) but the stack was built and run natively,
because the build machine could not reach Docker Hub. CI is the end-to-end proof on a clean machine.

## Repository layout

```
sources/          simulated sources: generator, sales API, publisher
extraction/       API client and file readers
ingestion/        incremental loaders, run bookkeeping, alerts
transformations/  dbt runner
dbt/              staging, intermediate, quarantine, marts, reporting, tests, macros, seeds
airflow/dags/     5 DAGs
warehouse/        DDL and sample SQL (warehouse/sample_queries.sql)
quality_checks/   DQ checks, report, pandas profiling
monitoring/       monitoring report
dashboards/       HTML dashboard, data exporter, Power BI measures and theme
benchmarks/       benchmark script and results
tests/            pytest unit and integration tests
docker/           Dockerfile and Postgres init
documentation/    architecture, technical challenges
reports/          DQ, monitoring, profiling and test results from the last run
data/             README and samples (full data is generated, not committed)
```

## Tools

Python 3.11 (pandas, requests, Flask, psycopg2, openpyxl), PostgreSQL 16, dbt-core 1.9, Apache Airflow
2.10, Docker Compose, pytest, GitHub Actions, GitHub Pages. Power BI measures (DAX) and a theme are
included for an optional Power BI version.
