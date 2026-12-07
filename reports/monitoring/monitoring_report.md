# Pipeline Monitoring Report

Generated 2026-12-07T01:21:09+00:00

- Pipeline runs: **10**, success rate **90.0%**, failed runs 1
- Records loaded by ingestion: **73,811**, rejected at ingestion: 25
- Alerts recorded: 1; sources currently down: none

## Ingestion runs

| run_id | status | duration_s | extracted | loaded | rejected | api_calls | records_per_minute |
|---|---|---|---|---|---|---|---|
| retail_ingestion__manual__2026-12-07T01:19:08+00:00 | success | 3.658 | 67185 | 67160 | 25 | 19 | 1396742 |
| retail_ingestion__manual__2026-12-07T01:20:10+00:00 | success | 2.211 | 6651 | 6651 | 0 | 12 | 278868 |

## By source

| source | task_runs | failed | loaded | rejected | rejected_pct | avg_seconds_when_loading |
|---|---|---|---|---|---|---|
| crm | 2 | 0 | 10840 | 0 | 0.000 | 0.072 |
| erp | 2 | 0 | 5960 | 0 | 0.000 | 0.468 |
| inventory | 2 | 0 | 20200 | 0 | 0.000 | 0.317 |
| logistics | 2 | 0 | 10382 | 0 | 0.000 | 0.198 |
| products | 2 | 0 | 5620 | 0 | 0.000 | 0.051 |
| sales_api | 2 | 0 | 20809 | 25 | 0.120 | 1.053 |

## Source health (latest probe)

| source | available | latency_ms | checked_at |
|---|---|---|---|
| crm | True | 5.5 | 2026-12-06 17:20:11.557587-08:00 |
| erp | True | 2.3 | 2026-12-06 17:20:11.565094-08:00 |
| inventory | True | 2.9 | 2026-12-06 17:20:11.561879-08:00 |
| logistics | True | 2.5 | 2026-12-06 17:20:11.571709-08:00 |
| products | True | 2.2 | 2026-12-06 17:20:11.568259-08:00 |
| sales_api | True | 203.9 | 2026-12-06 17:20:11.550782-08:00 |

## Freshness

| source | newest_source_record | last_ingested |
|---|---|---|
| erp |  | 2026-12-06 17:20:11.828567-08:00 |
| crm | 2026-08-25 01:53:26-07:00 | 2026-12-06 17:20:13.285858-08:00 |
| inventory |  | 2026-12-06 17:20:11.685341-08:00 |
| logistics |  | 2026-12-06 17:20:13.220946-08:00 |
| sales_api | 2026-06-30 16:27:52-07:00 | 2026-12-06 17:20:13.080486-08:00 |

## Ingestion failures and retries

| source | stage | failures | last_seen | example_error |
|---|---|---|---|---|
| sales_api | extract | 2 | 2026-12-06 17:20:12.528863-08:00 | HTTP 500 |

## Data quality trend

| run_id | checked_at | checks | passed | errors | warnings |
|---|---|---|---|---|---|
| retail_warehouse_load__manual__2026-12-07T01:19:26+00:00 | 2026-12-06 17:19:47.675285-08:00 | 23 | 17 | 0 | 6 |
| retail_warehouse_load__manual__2026-12-07T01:20:24+00:00 | 2026-12-06 17:20:49.103792-08:00 | 23 | 17 | 0 | 6 |

## Slowest dbt models (average)

| task_name | avg_seconds | runs |
|---|---|---|
| dbt:fact_shipments | 1.576 | 2 |
| dbt:fact_sales | 1.180 | 2 |
| dbt:q_inventory | 0.957 | 2 |
| dbt:stg_sales_orders | 0.467 | 2 |
| dbt:fact_inventory | 0.451 | 2 |
| dbt:stg_crm_customers | 0.449 | 2 |
| dbt:stg_inventory_snapshots | 0.412 | 2 |
| dbt:fact_purchase_orders | 0.411 | 2 |
| dbt:dim_customer | 0.349 | 2 |
| dbt:stg_product_catalog | 0.288 | 2 |

## Recent alerts

| created_at | component | severity | message |
|---|---|---|---|
| 2026-12-06 17:20:07.900687-08:00 | source:sales_api | error | source unavailable: ConnectionError: HTTPConnectionPool(host='localhost', port=5050): Max retries exceeded with url: /he |

## All runs

| run_id | pipeline | trigger_type | status | duration_s | error |
|---|---|---|---|---|---|
| retail_ingestion__manual__2026-12-07T01:19:08+00:00 | ingestion | airflow | success | 3.658 |  |
| retail_validation__manual__2026-12-07T01:19:13+00:00 | validation | airflow | success | 2.620 |  |
| retail_transformation__manual__2026-12-07T01:19:18+00:00 | transform | airflow | success | 3.377 |  |
| retail_warehouse_load__manual__2026-12-07T01:19:26+00:00 | warehouse_load | airflow | success | 32.956 |  |
| retail_reporting_refresh__manual__2026-12-07T01:20:01+00:00 | reporting | airflow | success | 3.275 |  |
| ingestion__20261207T012007__c9feb0 | ingestion | manual | failed | 0.039 | failed sources: ['sales_api'] |
| retail_ingestion__manual__2026-12-07T01:20:10+00:00 | ingestion | airflow | success | 2.211 |  |
| retail_validation__manual__2026-12-07T01:20:13+00:00 | validation | airflow | success | 2.079 |  |
| retail_transformation__manual__2026-12-07T01:20:17+00:00 | transform | airflow | success | 3.314 |  |
| retail_warehouse_load__manual__2026-12-07T01:20:24+00:00 | warehouse_load | airflow | success | 38.270 |  |
| retail_reporting_refresh__manual__2026-12-07T01:21:04+00:00 | reporting | airflow | running |  |  |
