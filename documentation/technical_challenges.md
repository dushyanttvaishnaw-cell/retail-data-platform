# Technical Challenges and Solutions

Every item below happened while building this project. Timings are the ones observed at the time
(see `benchmarks/development_measurements.md`); repeatable benchmarks are in `benchmarks/results.md`.

## 1. A dbt rebuild silently deleted the quarantine and reporting views
**Problem.** dbt rebuilds a table model by creating a new table, swapping it in and dropping the old one
with `DROP ... CASCADE`. Every view built on the old table goes with it. When the transformation DAG
rebuilt the staging tables, the quarantine views disappeared, and a dbt test that reads
`quarantine.q_sales_lines` failed with `relation does not exist`. The reporting views (what BI reads)
would also have vanished until the reporting DAG ran again.
**Solution.** Quarantine and reporting models are materialised as tables, so nothing downstream depends
on the staging objects at the database level. The transformation DAG runs dbt with
`--indirect-selection cautious` so tests that also depend on marts wait for the warehouse load DAG.

## 2. A dimension build took two minutes because of one correlated subquery
**Problem.** `dim_customer` counted merged duplicate CRM ids per customer with a correlated subquery
against a windowed view. Postgres re-evaluated the view for each of 9,501 rows: **118.66 s**.
**Solution.** Pre-aggregate once (`group by master_customer_id`) and left join: **0.20 s**.

## 3. Staging as views made every fact build slow
**Problem.** With staging models as views, each validation rule (`not exists` against the product
catalogue) re-ran the window functions that deduplicate the catalogue. `fact_inventory` took **27.73 s**.
**Solution.** Staging is materialised as tables (built once per run): **2.46 s**. The benchmark script
re-measures this comparison (`marts_build_staging_view_vs_table`).

## 4. Late-arriving parents: shipments that arrive before their order
**Problem.** 250 May orders only reached the sales API in June, but their carrier shipment records
arrived in May. They were correctly quarantined as "order does not exist". The incremental model for
`fact_shipments` only looked at shipments ingested since its last load, so these shipments would have
stayed in quarantine forever once their orders finally arrived.
**Solution.** The incremental filter also picks up shipments whose *parent order* was ingested since the
last load. After drop 2 the orphan count falls from 146 to exactly the 50 deliberately injected orphans.
An integration test (`test_incremental_build_equals_full_refresh`) proves the incremental result is
identical (row count, totals and an MD5 of every key and amount) to a full rebuild for all four facts.

## 5. Keeping history (SCD2) safe from full refreshes
**Problem.** dbt snapshots store history only from the moment they first run; a full rebuild or a new
environment cannot recreate earlier versions.
**Solution.** The raw layer is append-only and keeps every extracted version of every customer and every
price file, so `dim_customer` and `dim_product` rebuild their full Type 2 history from raw with window
functions (`lag` to detect a change, `lead` for `valid_to`). A custom generic test (`scd2_no_overlap`)
checks there are no gaps or overlaps and exactly one current version per key.

## 6. Watermarks that never skip or double-load data
**Problem.** If raw rows commit but the watermark update fails (or the reverse), the next run either
loses data or loads it twice.
**Solution.** Raw rows, quarantined rows and the new watermark (or the processed-file hash) are written in
one transaction. The failure test stops the API mid-run and checks that raw row counts and the watermark
are unchanged; the recovery test then checks the next run loads exactly the missing documents, once.

## 7. Rate limits and flaky APIs
**Problem.** The sales API returns HTTP 429 (with `Retry-After`) above 20 requests/second and random HTTP
500s when `SALES_API_FAILURE_RATE` is set. Treating 429 as an error would burn retries; retrying 400s
would loop forever.
**Solution.** The client waits the server's `Retry-After` on 429 without spending a retry, retries 5xx
and connection errors with exponential backoff (each attempt logged to `ops.ingestion_failures`), and
fails immediately on other 4xx. The full demo runs the drop-2 load against a 30% failure rate with 200-document pages.

## 8. Primary and foreign keys on tables dbt keeps replacing
**Problem.** Named constraints and indexes collided with the backup table dbt keeps during a swap, and
foreign keys from facts to dimensions disappeared whenever a dimension was rebuilt (the CASCADE again).
**Solution.** Post-hook macros (`ensure_pk`, `ensure_fk`, `ensure_index`) check the Postgres catalog and
add unnamed constraints only when missing. Facts run after dimensions, so their foreign keys are
re-created on every run, and a bad key fails the build loudly.

## 9. Airflow refused to import a DAG
**Problem.** `ValueError: non-default argument follows default argument` on import. A TaskFlow task had a
parameter named `run_id`; Airflow treats context names specially and gave it a default.
**Solution.** Renamed the parameter to `pipeline_run`.

## 10. The simulated data had to be reproducible
**Problem.** The generator used Python's `hash()` to pick which orders get the alternative timestamp
format. String hashing is randomised per process, so two runs with the same seed produced different files.
**Solution.** Use `zlib.crc32`, which is stable. A unit test generates the data twice and compares hashes.

## 11. A data quality check caught a bug in the generator
**Problem.** The "missing shipments" check reported 353 shipped orders without a shipment, but only 150
were injected on purpose. The generator stopped creating shipments at 10,000, leaving extra orders without
one.
**Solution.** Removed the cap. The check now reports 175, and every one is explained: 146 of the 150
orders deliberately left without a shipment (the other 4 are inside the check's 14-day grace period) plus
29 orders whose only shipment was quarantined for "delivered before shipped".

## 12. Small things that broke builds
* `dbt seed` failed with `syntax error at end of input`: in the YAML flow mapping
  `{usd_per_unit: numeric(12,6)}` the comma split the type. Quoting it fixed the seed.
* `column reference "email" is ambiguous` after joining staging to the identity table: fully qualified
  the columns in the hash.

## 13. No Docker in the build environment
The build machine's proxy blocks Docker Hub, so the Compose stack could only be validated
(`docker compose config`). The pipeline was built and run natively (PostgreSQL 16, Airflow 2.10.5,
dbt 1.9), and GitHub Actions runs the whole pipeline end to end on every push using a PostgreSQL service
container, which is the proof that a clean machine can build it.

## 14. Deadlock when switching staging between views and tables
**Problem.** The benchmark rebuilds the staging layer as views, then as tables. With dbt's 4 threads,
two models replacing objects at the same time each waited for a lock the other held (the rewrite rule of a
dependent view and the relation itself): `deadlock detected`.
**Solution.** Materialisation switches run with `--threads 1`; normal runs keep 4 threads because they
never change an object's type.

## 15. The slowest model was missing an index, not a better query
**Problem.** The first benchmark showed `fact_shipments` taking 12.6 s to rebuild after drop 2, ten times
longer than `fact_sales`. Its validation (`not exists` against the staged orders) and the late-arrival
filter were scanning `stg_sales_orders` once per shipment, because dbt tables have no indexes.
**Solution.** An `ensure_index` post-hook on the staging join keys. `fact_shipments` dropped to 0.52 s and
`fact_inventory` from 3.6 s to 0.53 s. The macro skips views, so the view-vs-table benchmark still runs.

## 16. Measured "optimisations" that were not
* **Vectorized pandas was slower.** Classifying date formats with `str.match` (one full pass per pattern)
  took 0.18 s; a row-wise `apply` with precompiled regexes that stops at the first match took 0.07 s
  (119,695 values, median of 3).
  The profiler uses the row-wise version.
* **Incremental is not always faster.** In the first benchmark run, the incremental `fact_purchase_orders`
  (delete+insert of a few hundred re-exported POs) took 0.585 s against 0.348 s for rebuilding the
  5,000-row table; in the final run it was 0.37 s vs 0.41 s. At this size the difference is noise. It
  stays incremental because its cost grows with the change set rather than with history. The big wins
  are on the larger facts (`fact_shipments` 0.38 s vs 3.45 s).

## 17. The first run on an empty warehouse failed, later runs did not
**Problem.** The warehouse-load DAG builds dimensions first, then facts. On a brand-new warehouse the
dimension step failed: dbt's default ("eager") test selection also ran the relationship tests *from the
facts to* those dimensions, and the facts did not exist yet. On an existing warehouse the old facts
were there, so the bug stayed hidden until the clean end-to-end run.
**Solution.** The dimension step uses `--indirect-selection cautious`; those tests run in the fact step.
This is why `scripts/full_demo.sh` always starts from an empty warehouse, and why CI runs it.
