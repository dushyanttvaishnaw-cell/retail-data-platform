# Measurements taken while building (not from the benchmark script)

These were observed during development on the build machine and are recorded as they happened.
The repeatable benchmark numbers are in `benchmarks/results.md` (produced by `benchmarks/run_benchmarks.py`).

| Date (UTC) | Model | Before | After | Change |
|---|---|---|---|---|
| 2026-12-07 | `fact_inventory` (first build, drop 1) | 27.73 s with staging models as views | 2.46 s with staging models as tables | Staging layer materialised as tables so the `not exists` SKU checks hit a small indexed-by-planner table instead of re-running window functions per row |
| 2026-12-07 | `dim_customer` | 118.66 s | 0.20 s | Replaced a correlated subquery (count of merged duplicate ids per customer, re-evaluating a windowed view per row) with one pre-aggregated join |
| 2026-12-07 | `fact_shipments` full refresh (after drop 2; "before" from the first benchmark run, "after" measured on the main warehouse) | 12.561 s | 0.52 s | Added indexes on the staging join keys (`stg_sales_orders.order_id`, `stg_product_catalog.sku`, `stg_shipments.order_id`, ...) through an `ensure_index` post-hook; the `not exists` validation checks became index lookups |
| 2026-12-07 | `fact_inventory` full refresh | 3.626 s | 0.53 s | Same change (index on `stg_product_catalog.sku`) |
| 2026-12-07 | Pandas date-format profiling | vectorized 0.1799 s | row-wise 0.0778 s | The "optimised" vectorized version was slower; kept the row-wise version (see results.md section 3) |
