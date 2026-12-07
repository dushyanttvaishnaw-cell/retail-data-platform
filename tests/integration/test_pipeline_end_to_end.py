"""End-to-end integration tests against PostgreSQL, in order:

  drop 1 initial load -> idempotent re-run -> dbt build + DQ -> API outage (fails cleanly)
  -> recovery -> incremental dbt == full refresh -> SCD2 / late-arriving / status updates
  -> a corrupt file is isolated.

Uses databases retail_test / crm_test and a temp data folder (see tests/conftest.py).
"""
import json
import shutil

import psycopg2
import pytest

from common.config import settings
from common.db import connect, fetch_all, fetch_value

pytestmark = pytest.mark.integration


def _admin_exec(sql: str) -> None:
    conn = psycopg2.connect(settings.dsn("postgres"))
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.close()


@pytest.fixture(scope="module")
def env():
    try:
        _admin_exec("select 1")
    except psycopg2.OperationalError as e:
        pytest.skip(f"PostgreSQL not reachable: {e}")
    for db in (settings.wh_db, settings.crm_db):
        _admin_exec(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
        _admin_exec(f"CREATE DATABASE {db}")
    from scripts import init_warehouse
    from sources.generator.generate import Generator
    init_warehouse.main()
    g = Generator(settings.data_dir / "generated")
    for step in (g.suppliers, g.products, g.customers, g.orders, g.shipments, g.inventory, g.purchase_orders):
        step()
    manifest = g.write()
    state = {"manifest": manifest, "generator": g, "server": None}
    _start_api(state)
    yield state
    _stop_api(state)


def _start_api(state):
    from sources.sales_api.app import BackgroundServer
    port = int(settings.sales_api_url.rsplit(":", 1)[1])
    state["server"] = BackgroundServer(port, rate_limit=1000, failure_rate=0).__enter__()


def _stop_api(state):
    if state["server"]:
        state["server"].__exit__(None, None, None)
        state["server"] = None


def count(table: str) -> int:
    return fetch_value(f"select count(*) from {table}")


def fact_fingerprints() -> dict:
    out = {}
    for table, key, measure in [("marts.fact_sales", "sales_key", "net_amount_usd"),
                                ("marts.fact_inventory", "inventory_key", "inventory_value_usd"),
                                ("marts.fact_purchase_orders", "purchase_order_key", "po_amount_usd"),
                                ("marts.fact_shipments", "shipment_key", "shipping_cost_usd")]:
        out[table] = fetch_all(f"""select count(*) as n, sum({measure}) as total,
                                          md5(string_agg({key}::text || ':' || coalesce({measure}::text, ''), ',' order by {key})) as digest
                                   from {table}""")[0]
    return out


# ----------------------------------------------------------------------------- tests
def test_initial_load_of_drop_1(env):
    from ingestion.run import run
    from sources.publish import publish
    publish(1)
    out = run()
    assert out["status"] == "success"
    docs = env["manifest"]["counts"]["api_documents_drop_1"]
    assert count("raw.sales_orders") + count("ops.quarantine") == docs
    assert count("ops.quarantine") == 25                     # orders without an order_id
    assert count("raw.crm_customers") == fetch_value("select count(*) from crm.customers", db=settings.crm_db)
    assert count("ops.processed_files") == sum(1 for p in settings.landing_dir.rglob("*") if p.is_file())
    assert fetch_value("select count(*) from ops.watermarks") == 2


def test_rerun_without_new_data_loads_nothing(env):
    from ingestion.run import run
    before = {t: count(t) for t in ("raw.sales_orders", "raw.crm_customers", "raw.inventory_snapshots", "raw.shipments")}
    out = run()
    assert out["status"] == "success"
    assert sum(out["loaded"].values()) == 0
    assert before == {t: count(t) for t in before}


def test_dbt_build_and_data_quality_on_drop_1(env):
    from quality_checks.checks import run_checks
    from transformations.dbt_runner import run_dbt
    run_dbt(["seed"])
    run_dbt(["build", "--full-refresh"])
    report = run_checks()
    assert report["summary"]["failed_error"] == 0, [c for c in report["checks"] if c["status"] == "fail"]
    assert count("marts.fact_sales") > 40_000


def test_api_outage_fails_cleanly_without_partial_data(env):
    from extraction.sales_api_client import ApiExhaustedError, SalesApiClient
    from ingestion import run_context as rc
    from ingestion.run import run
    from ingestion.sources import ingest_sales_api
    from sources.publish import publish
    publish(2)
    _stop_api(env)
    raw_before, wm_before = count("raw.sales_orders"), rc.get_watermark("sales_api")

    # 1) the orchestrated run sees the source is down, alerts, and marks the run failed
    out = run(["sales_api"])
    assert out["status"] == "failed" and out["failed"] == ["sales_api"]
    assert fetch_value("select count(*) from ops.alerts where component = 'source:sales_api'") >= 1

    # 2) a direct extraction attempt retries, logs every attempt, then fails without writing anything
    run_id = rc.start_run("ingestion", "test")
    client = SalesApiClient(settings.sales_api_url, backoff_base=0.01, max_retries=3, timeout=1,
                            on_failure=lambda a, e, c: rc.log_failure(run_id, "sales_api", "extract", e, a, c))
    with pytest.raises(ApiExhaustedError):
        ingest_sales_api(run_id, client=client)
    assert fetch_value("select count(*) from ops.ingestion_failures where run_id = %s", (run_id,)) == 4
    assert fetch_value("select status from ops.task_runs where run_id = %s", (run_id,)) == "failed"
    assert count("raw.sales_orders") == raw_before
    assert rc.get_watermark("sales_api") == wm_before


def test_recovery_loads_exactly_the_missing_data(env):
    from ingestion.run import run
    _start_api(env)
    raw_before = count("raw.sales_orders")
    out = run()
    assert out["status"] == "success"
    drop2_docs = env["manifest"]["counts"]["api_documents_drop_2"]
    assert count("raw.sales_orders") - raw_before == drop2_docs      # every new document, once
    assert run()["loaded"]["sales_api"] == 0                            # and nothing twice


def test_incremental_build_equals_full_refresh(env):
    from transformations.dbt_runner import run_dbt
    run_dbt(["build"])                       # incremental: only drop 2 changes processed
    incremental = fact_fingerprints()
    run_dbt(["build", "--full-refresh"])     # rebuild everything from raw
    full = fact_fingerprints()
    assert incremental == full


def test_scd2_late_arriving_and_status_updates_after_drop_2(env):
    g = env["generator"]
    changed_customers = fetch_value("select count(distinct customer_id) from marts.dim_customer where version_number > 1")
    assert 0.9 * len(g.customer_changes) <= changed_customers <= len(g.customer_changes)
    repriced = fetch_value("select count(distinct sku) from marts.dim_product where version_number > 1 and price_source = 'price_update'")
    assert 0.95 * len(g.june_price_changes) <= repriced <= len(g.june_price_changes)
    # facts point at the version that was valid when the order was placed
    assert fetch_value("""select count(*) from marts.fact_sales f join marts.dim_product p on p.product_key = f.product_key
                          where not (f.order_ts >= p.valid_from and f.order_ts < p.valid_to)""") == 0
    # shipments that arrived before their (late) orders are no longer orphans; only the injected orphans remain
    assert fetch_value("select count(*) from quarantine.q_shipments where reject_reason = 'order does not exist'") \
        == g.issues["shipments_orphan_order_reference"]
    # orders updated in June now carry their new status
    updated = [u["order_id"] for u in g.order_updates]
    statuses = fetch_all("select distinct order_status from marts.fact_sales where order_id = any(%s)", (updated,))
    assert [s["order_status"] for s in statuses] == ["returned"]


def test_data_quality_after_drop_2(env):
    from quality_checks.checks import run_checks
    report = run_checks()
    assert report["summary"]["failed_error"] == 0
    by_name = {c["check_name"]: c for c in report["checks"]}
    issues = env["manifest"]["deliberate_data_quality_issues"]
    assert by_name["negative_inventory_rejected"]["failed_rows"] == issues["inventory_negative_quantity"]
    assert by_name["future_dated_orders_rejected"]["failed_rows"] == issues["sales_future_order_date"]
    assert by_name["raw_duplicate_api_documents"]["failed_rows"] == issues["sales_duplicate_documents"]


def test_corrupt_file_is_isolated_and_logged(env):
    from ingestion import run_context as rc
    from ingestion.sources import ingest_erp, ingest_inventory
    bad_xlsx = settings.landing_dir / "erp" / "purchase_orders_2026-07.xlsx"
    bad_csv = settings.landing_dir / "inventory" / "WH01" / "inventory_WH01_2026-07-31.csv"
    good_csv = settings.landing_dir / "inventory" / "WH02" / "inventory_WH02_2026-07-31.csv"
    bad_xlsx.write_bytes(b"this is not an excel file")
    bad_csv.write_text("snapshot_date,warehouse_code\n2026-07-31,WH01\n")          # required columns missing
    shutil.copy(next((settings.landing_dir / "inventory" / "WH02").glob("*2026-06-30.csv")), good_csv)
    good_csv.write_text(good_csv.read_text().replace("06/30/2026", "07/31/2026"))
    run_id = rc.start_run("ingestion", "test")
    erp, inv = ingest_erp(run_id), ingest_inventory(run_id)
    assert erp.extra["files_failed"] == 1 and inv.extra["files_failed"] == 1
    assert inv.records_loaded > 0                                                  # the good file still loaded
    failed_files = {r["f"] for r in fetch_all("select context->>'file' as f from ops.ingestion_failures where run_id = %s", (run_id,))}
    assert failed_files == {"erp/purchase_orders_2026-07.xlsx", "inventory/WH01/inventory_WH01_2026-07-31.csv"}
    assert fetch_value("select count(*) from ops.alerts where run_id = %s", (run_id,)) == 2
    # unprocessed files are retried on the next run once fixed: they were never marked processed
    assert fetch_value("select count(*) from ops.processed_files where file_name like '%%2026-07%%' and source = 'erp'") == 0
