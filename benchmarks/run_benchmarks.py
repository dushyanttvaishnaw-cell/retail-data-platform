"""Repeatable performance benchmarks. Every number in benchmarks/results.md comes from this script.

Runs in its own databases (retail_bench, crm_bench) and data folder, so it never touches the
real warehouse. Each timing is repeated and the median is reported with min and max.

    python -m benchmarks.run_benchmarks              # ~5 minutes
"""
from __future__ import annotations

import os
import platform
import statistics
import tempfile
import time

BENCH_DIR = tempfile.mkdtemp(prefix="retail_bench_")
BENCH_PORT = 5098
os.environ.update({"WAREHOUSE_DB": "retail_bench", "CRM_DB": "crm_bench", "DATA_DIR": BENCH_DIR,
                   "REPORTS_DIR": os.path.join(BENCH_DIR, "reports"), "SALES_API_URL": f"http://127.0.0.1:{BENCH_PORT}",
                   "ALERT_WEBHOOK_URL": ""})

import json  # noqa: E402
from datetime import datetime, timezone  # noqa: E402
from pathlib import Path  # noqa: E402

import psycopg2  # noqa: E402

from common.config import ROOT, settings  # noqa: E402
from common.db import connect, fetch_value  # noqa: E402

REPEAT = 3
OUT_JSON = ROOT / "benchmarks" / "results.json"
OUT_MD = ROOT / "benchmarks" / "results.md"


def timed(fn, repeat=REPEAT, setup=None):
    runs = []
    for _ in range(repeat):
        if setup:
            setup()
        t0 = time.perf_counter()
        fn()
        runs.append(time.perf_counter() - t0)
    return {"median_s": round(statistics.median(runs), 4), "min_s": round(min(runs), 4), "max_s": round(max(runs), 4),
            "runs": [round(r, 4) for r in runs]}


def admin(sql):
    conn = psycopg2.connect(settings.dsn("postgres"))
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.close()


def fresh_databases():
    for db in (settings.wh_db, settings.crm_db):
        admin(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
        admin(f"CREATE DATABASE {db}")
    from scripts import init_warehouse
    init_warehouse.main()


# ----------------------------------------------------------------------------- 1. raw load: INSERT vs COPY
def bench_load_methods(results):
    from ingestion.sources import _load
    lines = (settings.data_dir / "generated" / "drop_1" / "sales_api" / "orders.jsonl").read_text().splitlines()
    rows = []
    for ln in lines:
        d = json.loads(ln)
        if d.get("order_id"):
            rows.append([d["order_id"], d["updated_at"], ln, 1, "bench"])
    cols = ["order_id", "source_updated_at", "payload", "_api_page", "_batch_id"]

    def run(method):
        with connect() as conn, conn.cursor() as cur:
            _load(cur, "raw.sales_orders", cols, rows, method)
            conn.rollback()           # keep the table empty between repetitions
    out = {}
    for method in ("insert", "copy"):
        t = timed(lambda: run(method))
        t["records"] = len(rows)
        t["records_per_minute"] = round(len(rows) / t["median_s"] * 60)
        out[method] = t
    out["speedup_x"] = round(out["insert"]["median_s"] / out["copy"]["median_s"], 1)
    results["raw_load_insert_vs_copy"] = out


# ----------------------------------------------------------------------------- 2. API page size
def bench_api_page_size(results):
    from extraction.sales_api_client import SalesApiClient
    from sources.sales_api.app import BackgroundServer
    out = {}
    with BackgroundServer(BENCH_PORT, rate_limit=20, failure_rate=0) as srv:
        for size in (100, 500, 1000):
            stats = {}

            def run():
                r = SalesApiClient(settings.sales_api_url, page_size=size).fetch_updated_since("1970-01-01T00:00:00Z")
                stats.update(docs=len(r.documents), api_calls=r.api_calls, rate_limited=r.rate_limited)
            t = timed(run)
            time.sleep(1.5)       # let the token bucket refill between settings
            out[f"page_size_{size}"] = {**t, **stats, "docs_per_minute": round(stats["docs"] / t["median_s"] * 60)}
    out["rate_limit_per_sec"] = 20
    results["api_page_size"] = out


# ----------------------------------------------------------------------------- 3. pandas: row-wise vs vectorized
def bench_pandas(results):
    import pandas as pd
    from quality_checks.profiling import detect_formats_rowwise, detect_formats_vectorized, read_table
    s = pd.concat([read_table("raw.inventory_snapshots", ["snapshot_date"])["snapshot_date"],
                   read_table("raw.purchase_orders", ["order_date"])["order_date"]] * 5, ignore_index=True)
    a, b = detect_formats_rowwise(s), detect_formats_vectorized(s)
    assert a == b, (a, b)            # both implementations must agree before timing them
    out = {"values": int(len(s)), "rowwise_apply": timed(lambda: detect_formats_rowwise(s)),
           "vectorized": timed(lambda: detect_formats_vectorized(s))}
    out["speedup_x"] = round(out["rowwise_apply"]["median_s"] / out["vectorized"]["median_s"], 1)
    results["pandas_date_format_detection"] = out


# ----------------------------------------------------------------------------- 4. ingestion end-to-end
def bench_ingestion(results, label):
    from ingestion.run import run
    from sources.sales_api.app import BackgroundServer
    with BackgroundServer(BENCH_PORT, rate_limit=20, failure_rate=0):
        t0 = time.perf_counter()
        out = run()
        secs = time.perf_counter() - t0
    loaded = sum(out["loaded"].values())
    results.setdefault("ingestion_runs", {})[label] = {
        "seconds": round(secs, 2), "records_loaded": loaded, "records_rejected": sum(out["rejected"].values()),
        "records_per_minute": round(loaded / secs * 60) if secs else None, "status": out["status"]}


# ----------------------------------------------------------------------------- 5. dbt full vs incremental
def bench_dbt(results):
    from transformations.dbt_runner import run_dbt
    from sources.publish import publish
    run_dbt(["seed"])
    first = run_dbt(["build", "--full-refresh"])
    results["dbt_initial_full_build_drop_1"] = {"seconds": first["seconds"]}

    # staging as views vs tables: rebuild two facts from the same raw data both ways.
    # (Rebuilding every mart on views takes several minutes per run, so the comparison uses
    # fact_inventory + fact_purchase_orders, which only depend on staging, not on other facts.)
    out = {"models": ["fact_inventory", "fact_purchase_orders"]}
    for mat in ("view", "table"):
        vars_arg = ["--vars", json.dumps({"staging_materialization": mat})]
        # one thread: swapping tables <-> views in parallel deadlocks on the dependent views' rewrite rules
        run_dbt(["run", "--select", "staging", "intermediate", "--threads", "1"] + vars_arg)
        t = timed(lambda: run_dbt(["run", "--select", "fact_inventory", "fact_purchase_orders", "--full-refresh"] + vars_arg), repeat=2)
        out[f"staging_as_{mat}"] = t
    run_dbt(["run", "--select", "staging", "intermediate", "quarantine", "--threads", "1"])
    out["speedup_x"] = round(out["staging_as_view"]["median_s"] / out["staging_as_table"]["median_s"], 1)
    results["marts_build_staging_view_vs_table"] = out

    publish(2)
    bench_ingestion(results, "drop_2_incremental")
    raw_new = fetch_value("select count(*) from raw.sales_orders where _ingested_at > now() - interval '10 minutes'")
    inc = run_dbt(["build"])
    full = run_dbt(["build", "--full-refresh"])
    results["dbt_full_vs_incremental_drop_2"] = {
        "incremental_seconds": inc["seconds"], "full_refresh_seconds": full["seconds"],
        "speedup_x": round(full["seconds"] / inc["seconds"], 2),
        "new_sales_documents": raw_new,
        "fact_node_seconds": {
            n["node"].split(".")[-1]: {"incremental": n["seconds"],
                                       "full": next(m["seconds"] for m in full["nodes"] if m["node"] == n["node"])}
            for n in inc["nodes"] if n["node"].split(".")[-1].startswith("fact_")},
        "note": "dbt build time includes tests and seeds-free model runs; most of the total is fixed per-node overhead",
    }


# ----------------------------------------------------------------------------- 6. query performance
def bench_queries(results):
    q = """select d.year_month, p.category, sum(f.net_amount_usd)
           from marts.fact_sales f join marts.dim_date d on d.date_key = f.order_date_key
           join marts.dim_product p on p.product_key = f.product_key
           where f.order_date_key between 20260101 and 20260331 and f.is_recognized_revenue
           group by 1, 2"""
    point = "select * from marts.fact_sales where order_id = 'SO-0012345'"

    def explain(sql):
        with connect() as conn, conn.cursor() as cur:
            cur.execute("explain (analyze, format json) " + sql)
            plan = cur.fetchone()[0][0]
        return round(plan["Execution Time"], 3), plan["Plan"]["Node Type"]

    def stats(sql):
        runs = [explain(sql) for _ in range(7)]
        times = [r[0] for r in runs]
        return {"median_ms": round(statistics.median(times), 3), "min_ms": min(times), "max_ms": max(times), "top_plan_node": runs[0][1]}

    with connect() as conn, conn.cursor() as cur:
        cur.execute("analyze marts.fact_sales")
    out = {"with_indexes": {"quarter_by_category": stats(q), "single_order_lookup": stats(point)}}
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""select indexname, indexdef from pg_indexes where schemaname='marts' and tablename='fact_sales'
                       and indexdef not like '%%UNIQUE%%'""")
        idx = cur.fetchall()
        for name, _ in idx:
            cur.execute(f"drop index marts.{name}")
        cur.execute("analyze marts.fact_sales")
    out["without_indexes"] = {"quarter_by_category": stats(q), "single_order_lookup": stats(point)}
    with connect() as conn, conn.cursor() as cur:
        for _, ddl in idx:
            cur.execute(ddl)
        cur.execute("analyze marts.fact_sales")
    out["indexes_tested"] = [d for _, d in idx]
    # pre-aggregated reporting table vs aggregating the star schema on the fly
    agg = """select year_month, category, sum(net_revenue_usd) from reporting.rpt_sales_monthly group by 1, 2"""
    star = """select d.year_month, p.category, sum(f.net_amount_usd) filter (where f.is_recognized_revenue)
              from marts.fact_sales f join marts.dim_date d on d.date_key = f.order_date_key
              join marts.dim_product p on p.product_key = f.product_key group by 1, 2"""
    out["dashboard_query_reporting_table"] = stats(agg)
    out["dashboard_query_star_schema"] = stats(star)
    out["fact_sales_rows"] = fetch_value("select count(*) from marts.fact_sales")
    results["query_performance"] = out


def bench_volumes(results):
    tables = ["raw.sales_orders", "raw.crm_customers", "raw.inventory_snapshots", "raw.purchase_orders", "raw.shipments",
              "raw.product_catalog", "marts.fact_sales", "marts.fact_inventory", "marts.fact_purchase_orders",
              "marts.fact_shipments", "marts.dim_customer", "marts.dim_product"]
    results["data_volumes"] = {t: fetch_value(f"select count(*) from {t}") for t in tables}
    results["database_size_mb"] = round(int(fetch_value("select pg_database_size(current_database())")) / 1e6, 1)
    q = int(fetch_value("select coalesce(sum(records), 0) from quarantine.quarantine_summary"))
    raw = sum(results["data_volumes"][t] for t in ["raw.sales_orders", "raw.inventory_snapshots", "raw.purchase_orders", "raw.shipments"])
    results["failed_record_pct"] = {"rejected_records": int(q), "raw_records_checked": raw, "pct": round(100 * q / raw, 2)}


def main():
    results = {"started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
               "machine": {"python": platform.python_version(), "platform": platform.platform(), "cpus": os.cpu_count(),
                           "postgres": None},
               "repeat": REPEAT}
    fresh_databases()
    results["machine"]["postgres"] = fetch_value("show server_version")
    from sources.generator.generate import main as generate
    from sources.publish import publish
    import contextlib, io
    with contextlib.redirect_stdout(io.StringIO()):
        generate()
    publish(1)
    print("1/6 load methods");   bench_load_methods(results)
    print("2/6 api page size");  bench_api_page_size(results)
    print("3/6 ingestion");      bench_ingestion(results, "drop_1_initial")
    print("4/6 pandas");         bench_pandas(results)
    print("5/6 dbt");            bench_dbt(results)
    print("6/6 queries");        bench_queries(results)
    bench_volumes(results)
    results["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    OUT_JSON.write_text(json.dumps(results, indent=2, default=float))
    OUT_MD.write_text(render_markdown(results))
    print(OUT_MD.read_text())


def render_markdown(r: dict) -> str:
    L = ["# Benchmark Results", "",
         f"Measured {r['started_at']} on {r['machine']['platform']}, {r['machine']['cpus']} CPUs, "
         f"Python {r['machine']['python']}, PostgreSQL {r['machine']['postgres']}. "
         f"Generated by `python -m benchmarks.run_benchmarks`; each timing repeated {r['repeat']}x, median shown (min to max in brackets). "
         "Data is the simulated dataset; timings are real.", ""]
    lm = r["raw_load_insert_vs_copy"]
    L += ["## 1. Raw load: row-by-row INSERT vs COPY", "",
          "| Method | Records | Median s | Records/min |", "|---|---|---|---|"]
    for m in ("insert", "copy"):
        L.append(f"| {m} | {lm[m]['records']:,} | {lm[m]['median_s']} ({lm[m]['min_s']} to {lm[m]['max_s']}) | {lm[m]['records_per_minute']:,} |")
    L += ["", f"COPY is **{lm['speedup_x']}x** faster. The pipeline uses COPY.", ""]
    ap = r["api_page_size"]
    L += [f"## 2. Sales API page size (server rate limit {ap['rate_limit_per_sec']} requests/s)", "",
          "| Page size | API calls | Rate-limited (429) | Median s | Docs/min |", "|---|---|---|---|---|"]
    for k in ("page_size_100", "page_size_500", "page_size_1000"):
        v = ap[k]
        L.append(f"| {k.split('_')[-1]} | {v['api_calls']} | {v['rate_limited']} | {v['median_s']} ({v['min_s']} to {v['max_s']}) | {v['docs_per_minute']:,} |")
    L += ["", "Under a request-rate limit, the number of calls decides the run time, so the pipeline uses the API maximum (1000). "
          "Trade-off: a failed page retries more data at once, which is cheap here (one page is under 1 MB).", ""]
    pd_ = r["pandas_date_format_detection"]
    L += ["## 3. Pandas: row-wise apply vs vectorized string matching", "",
          f"Classifying the date format of {pd_['values']:,} raw values (both versions return identical counts).", "",
          "| Implementation | Median s |", "|---|---|",
          f"| Series.apply (row-wise) | {pd_['rowwise_apply']['median_s']} ({pd_['rowwise_apply']['min_s']} to {pd_['rowwise_apply']['max_s']}) |",
          f"| str.match (vectorized) | {pd_['vectorized']['median_s']} ({pd_['vectorized']['min_s']} to {pd_['vectorized']['max_s']}) |",
          "", (f"Vectorized was **{pd_['speedup_x']}x** faster." if pd_['speedup_x'] >= 1 else
               f"Result: the vectorized version was **slower** (row-wise took {pd_['speedup_x']}x its time). Seven full-column "
               "regex passes cost more than one pass that stops at the first matching pattern, so the profiler uses the row-wise "
               "version. Vectorizing is not automatically faster; measure it."), ""]
    L += ["## 4. Ingestion runs (all six sources)", "", "| Run | Seconds | Records loaded | Rejected | Records/min |", "|---|---|---|---|---|"]
    for k, v in r["ingestion_runs"].items():
        L.append(f"| {k} | {v['seconds']} | {v['records_loaded']:,} | {v['records_rejected']} | {v['records_per_minute']:,} |")
    sv = r["marts_build_staging_view_vs_table"]
    L += ["", "## 5. Transformations", "",
          f"Initial full dbt build (drop 1): {r['dbt_initial_full_build_drop_1']['seconds']} s.", "",
          "Rebuilding fact_inventory + fact_purchase_orders with the staging layer as views vs as tables (2 runs each):", "",
          "| Staging materialization | Median s |", "|---|---|",
          f"| view | {sv['staging_as_view']['median_s']} ({sv['staging_as_view']['min_s']} to {sv['staging_as_view']['max_s']}) |",
          f"| table | {sv['staging_as_table']['median_s']} ({sv['staging_as_table']['min_s']} to {sv['staging_as_table']['max_s']}) |",
          "", f"Speed-up: **{sv['speedup_x']}x**.", ""]
    fi = r["dbt_full_vs_incremental_drop_2"]
    L += ["Full refresh vs incremental after drop 2 arrives (whole `dbt build`, including tests):", "",
          f"| Mode | Seconds |", "|---|---|",
          f"| incremental | {fi['incremental_seconds']} |", f"| full refresh | {fi['full_refresh_seconds']} |", "",
          f"Speed-up: **{fi['speedup_x']}x** for the whole build. Per fact model (on a small change set, delete+insert "
          "can cost more than a rebuild of a small table, as fact_purchase_orders shows when that happens):", "",
          "| Model | Incremental s | Full refresh s |", "|---|---|---|"]
    for k, v in fi["fact_node_seconds"].items():
        L.append(f"| {k} | {v['incremental']} | {v['full']} |")
    qp = r["query_performance"]
    L += ["", f"## 6. Query performance (EXPLAIN ANALYZE, {qp['fact_sales_rows']:,} fact_sales rows, 7 runs, median)", "",
          "| Query | With indexes ms | Without indexes ms |", "|---|---|---|"]
    for k in ("quarter_by_category", "single_order_lookup"):
        a, b = qp["with_indexes"][k], qp["without_indexes"][k]
        L.append(f"| {k} | {a['median_ms']} ({a['top_plan_node']}) | {b['median_ms']} ({b['top_plan_node']}) |")
    L += ["", "| Dashboard query (revenue by month x category) | Median ms |", "|---|---|",
          f"| pre-aggregated reporting table | {qp['dashboard_query_reporting_table']['median_ms']} |",
          f"| aggregating the star schema | {qp['dashboard_query_star_schema']['median_ms']} |", ""]
    fr = r["failed_record_pct"]
    L += ["## 7. Data volume and rejected records", "", "| Table | Rows |", "|---|---|"]
    L += [f"| {t} | {n:,} |" for t, n in r["data_volumes"].items()]
    L += ["", f"Database size: {r['database_size_mb']} MB. Rejected records: {fr['rejected_records']:,} of "
          f"{fr['raw_records_checked']:,} raw records (**{fr['pct']}%**), all of them deliberately injected problems.", ""]
    return "\n".join(L)


if __name__ == "__main__":
    main()
