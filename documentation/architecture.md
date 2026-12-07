# Architecture

## Data flow

```mermaid
flowchart LR
  subgraph Sources["Simulated source systems"]
    API["Sales API (Flask)<br/>paginated, rate limited,<br/>injectable 500s"]
    CRM[("CRM database<br/>PostgreSQL")]
    INV["Inventory CSVs<br/>6 warehouses"]
    ERP["ERP Excel<br/>suppliers + POs"]
    PRD["Product CSV +<br/>price-update Excel"]
    SHP["Carrier JSON<br/>UPS / FedEx / USPS"]
  end
  subgraph Ingestion["Python ingestion"]
    EXT["extract + quarantine<br/>watermarks / file hashes<br/>retries, logs, alerts"]
  end
  subgraph DW["PostgreSQL warehouse (retail_dw)"]
    RAW["raw<br/>append-only, every version"]
    OPS["ops<br/>runs, tasks, watermarks,<br/>failures, quarantine, DQ, alerts"]
    STG["staging + intermediate (dbt)<br/>clean, dedupe, identity resolution,<br/>business rules, SCD2"]
    Q["quarantine (dbt)<br/>rejected rows + reasons"]
    MART["marts (dbt)<br/>star schema"]
    RPT["reporting (dbt)<br/>BI tables"]
  end
  DASH["HTML dashboard<br/>(GitHub Pages)"]
  PBI["Power BI<br/>(optional)"]
  API --> EXT; CRM --> EXT; INV --> EXT; ERP --> EXT; PRD --> EXT; SHP --> EXT
  EXT --> RAW; EXT --> OPS
  RAW --> STG --> MART --> RPT
  STG --> Q
  RPT --> DASH; OPS --> DASH; RPT --> PBI
```

## Orchestration

Five Airflow DAGs chained by Airflow Datasets, so each starts when the previous one publishes its output.

```mermaid
flowchart LR
  A["retail_ingestion<br/>daily 02:00 UTC<br/>health check + 6 parallel loads"] -- raw --> B["retail_validation<br/>raw checks +<br/>dbt source tests"]
  B -- raw_validated --> C["retail_transformation<br/>dbt seed + staging/intermediate"]
  C -- staging --> D["retail_warehouse_load<br/>dimensions -> facts -> DQ suite"]
  D -- marts --> E["retail_reporting_refresh<br/>reporting tables, monitoring report,<br/>dashboard data"]
```

* Retries: 3 by default (5 for each source load) with exponential backoff; `on_retry_callback` and
  `on_failure_callback` write to `ops.alerts` and post to `ALERT_WEBHOOK_URL` when set.
* Incremental by default. `retail_transformation` and `retail_warehouse_load` accept
  `{"full_refresh": true}`; `retail_ingestion` accepts `{"reset_watermark": {"sales_api": "<ISO time>"}}`
  to re-pull a window (backfill). Re-pulled records are deduplicated in staging.
* Idempotent: re-running any DAG with no new data loads nothing (tested).

## Star schema

```mermaid
erDiagram
  dim_date ||--o{ fact_sales : order_date_key
  dim_customer ||--o{ fact_sales : customer_key
  dim_product ||--o{ fact_sales : product_key
  dim_warehouse ||--o{ fact_sales : warehouse_key
  dim_date ||--o{ fact_inventory : snapshot_date_key
  dim_product ||--o{ fact_inventory : product_key
  dim_warehouse ||--o{ fact_inventory : warehouse_key
  dim_date ||--o{ fact_purchase_orders : order_date_key
  dim_supplier ||--o{ fact_purchase_orders : supplier_key
  dim_product ||--o{ fact_purchase_orders : product_key
  dim_date ||--o{ fact_shipments : shipped_date_key
  dim_customer ||--o{ fact_shipments : customer_key
  dim_warehouse ||--o{ fact_shipments : warehouse_key
  fact_sales { bigint sales_key PK  text order_line_id  int quantity  numeric net_amount_usd  numeric gross_margin_usd }
  fact_inventory { bigint inventory_key PK  int qty_on_hand  numeric inventory_value_usd  bool is_below_reorder_point }
  fact_purchase_orders { bigint purchase_order_key PK  text po_number  numeric po_amount_usd  bool is_on_time  numeric fill_rate }
  fact_shipments { bigint shipment_key PK  text tracking_number  numeric transit_days  bool is_on_time }
  dim_customer { bigint customer_key PK  text customer_id  text region  timestamp valid_from  timestamp valid_to  bool is_current }
  dim_product { bigint product_key PK  text sku  numeric list_price_usd  timestamp valid_from  timestamp valid_to  bool is_current }
  dim_supplier { bigint supplier_key PK  text supplier_id }
  dim_warehouse { bigint warehouse_key PK  text warehouse_code }
  dim_date { int date_key PK  date full_date }
```

| Table | Grain | Load | Notes |
|---|---|---|---|
| fact_sales | order line | incremental, delete+insert by order_id | rebuilds whole orders, so late arrivals and status changes replace old rows |
| fact_inventory | warehouse x SKU x month-end | incremental by inventory_key | snapshot fact: never sum across dates |
| fact_purchase_orders | purchase order | incremental by po_number | re-exported POs replace older versions |
| fact_shipments | tracking number | incremental by tracking_number | also re-checks shipments whose order arrived late |
| dim_customer | customer version (SCD2) | full rebuild from raw history | duplicates merged by identity resolution first |
| dim_product | product price version (SCD2) | full rebuild from raw history | name/brand/category type 1, price and cost type 2 |

Surrogate keys are deterministic BIGINTs (first 60 bits of an MD5 of the business key), so a dimension
rebuild produces the same keys and incremental facts stay valid. Primary keys, foreign keys and indexes
are added by dbt post-hooks (`dbt/macros/constraints.sql`).

## Data quality, in three places

1. **Ingestion** quarantines records that cannot be tracked (no primary key) and isolates unreadable
   files (logged, alerted, retried next run because they are never marked processed).
2. **dbt** applies business rules in `int_*_validated` models; rejected rows go to `quarantine.q_*` with
   a reason, and 63 dbt tests check keys, relationships, accepted values, SCD2 integrity and
   reconciliation.
3. **`quality_checks/checks.py`** runs 23 SQL checks after every warehouse load (duplicates, null keys,
   referential integrity, invalid ids, negative inventory, bad dates, sales and PO reconciliation, missing
   shipments, SCD2 currency, rejected-record rate) and writes `reports/dq/dq_report_latest.md`.

## Repository layout

| Folder | Contents |
|---|---|
| `sources/` | simulated source systems: data generator, Flask sales API, publisher |
| `extraction/` | API client (pagination, rate limits, retries) and file readers |
| `ingestion/` | per-source incremental loaders, run bookkeeping, alerts |
| `transformations/` | dbt runner that records per-model timings |
| `dbt/` | dbt project: staging, intermediate, quarantine, marts, reporting, tests, macros, seeds |
| `airflow/dags/` | the five DAGs |
| `warehouse/` | DDL for raw and ops schemas, sample analytical SQL |
| `quality_checks/` | DQ checks + report, pandas profiling of the raw layer |
| `monitoring/` | monitoring report from the ops schema |
| `dashboards/` | HTML dashboard (site/), data exporter, Power BI measures and theme |
| `benchmarks/` | benchmark script and results |
| `tests/` | pytest unit and integration tests |
| `docker/`, `docker-compose.yml` | containerised stack (Postgres, API, Airflow) |
| `reports/` | outputs of the last full run: DQ, monitoring, profiling, test results |
