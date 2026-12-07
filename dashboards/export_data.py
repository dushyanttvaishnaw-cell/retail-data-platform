"""Export the reporting layer and pipeline metadata to one JSON file that the static HTML
dashboard (dashboards/site/index.html) reads. This is the dashboard's "refresh".

    python -m dashboards.export_data
"""
from __future__ import annotations

import json
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

from common.config import ROOT, settings
from common.db import fetch_all

OUT = ROOT / "dashboards" / "site" / "data" / "dashboard_data.json"


def _clean(v):
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    return v


def _rows(sql: str) -> list[dict]:
    return [{k: _clean(v) for k, v in r.items()} for r in fetch_all(sql)]


def export(path: Path = OUT) -> dict:
    data = {
        "meta": {
            "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "simulated_data": True,
            "note": "All business data is synthetic, produced by sources/generator (seed 42). Pipeline metrics are real measurements from the pipeline runs that built this file.",
        },
        "sales_monthly": _rows("""select year_month, category, customer_region as region, channel, orders, order_lines,
                                         coalesce(units_sold,0) units, coalesce(net_revenue_usd,0) net, coalesce(gross_sales_usd,0) gross,
                                         coalesce(discounts_usd,0) discounts, coalesce(cogs_usd,0) cogs, coalesce(gross_margin_usd,0) margin,
                                         coalesce(returns_usd,0) returns, cancelled_orders
                                  from reporting.rpt_sales_monthly order by 1"""),
        "orders_monthly": _rows("""select d.year_month, count(distinct f.order_id) orders,
                                          count(distinct f.order_id) filter (where f.is_recognized_revenue) revenue_orders,
                                          count(distinct case when f.customer_key <> -1 then f.customer_key end) customers
                                   from marts.fact_sales f join marts.dim_date d on d.date_key = f.order_date_key
                                   group by 1 order by 1"""),
        "orders_by_dims": _rows("""select d.year_month, c.region, f.channel,
                                          count(distinct f.order_id) orders,
                                          count(distinct f.order_id) filter (where f.is_recognized_revenue) revenue_orders,
                                          count(distinct f.order_id) filter (where f.order_status = 'returned') returned_orders
                                   from marts.fact_sales f join marts.dim_date d on d.date_key = f.order_date_key
                                   join marts.dim_customer c on c.customer_key = f.customer_key
                                   group by 1, 2, 3 order by 1"""),
        "top_products": _rows("""select sku, product_name, category, brand, units_sold units, net_revenue_usd net, margin_pct
                                 from reporting.rpt_top_products order by net_revenue_usd desc limit 15"""),
        "inventory_monthly": _rows("""select year_month, warehouse_code, warehouse_name, category, sku_locations, units_on_hand units,
                                             inventory_value_usd value, below_reorder_point below_reorder, stockouts
                                      from reporting.rpt_inventory_monthly order by 1"""),
        "supplier_performance": _rows("""select supplier_id, supplier_name, country, purchase_orders, spend_usd spend, on_time_rate,
                                                avg_actual_lead_time_days lead_time, quoted_lead_time_days quoted_lead_time, fill_rate
                                         from reporting.rpt_supplier_performance order by spend_usd desc"""),
        "po_monthly": _rows("select * from reporting.rpt_purchase_orders_monthly order by 1"),
        "shipments_monthly": _rows("select * from reporting.rpt_shipments_monthly order by 1, 2"),
        "pipeline_runs": _rows("""select run_id, pipeline, trigger_type, status, started_at, duration_s, records_extracted,
                                         records_loaded, records_rejected, api_calls, error
                                  from reporting.rpt_pipeline_runs order by started_at"""),
        "ingestion_tasks": _rows("""select t.run_id, t.task_name, t.source, t.status, t.duration_s, t.records_extracted,
                                           t.records_loaded, t.records_rejected, t.api_calls, t.started_at
                                    from ops.task_runs t where t.task_name like 'ingest_%' order by t.started_at"""),
        "dbt_models": _rows("""select task_name, round(avg(duration_s), 3) avg_seconds, max(records_loaded) rows_last,
                                      count(*) runs
                               from ops.task_runs where source = 'dbt' and task_name like 'dbt:%' group by 1 order by 2 desc"""),
        "dq_latest": _rows("select check_name, layer, severity, status, failed_rows, details from reporting.rpt_dq_latest order by dq_id"),
        "dq_trend": _rows("""select run_id, min(checked_at) checked_at, count(*) filter (where status='pass') passed,
                                    count(*) filter (where status='fail' and severity='error') errors,
                                    count(*) filter (where status='fail' and severity='warn') warnings
                             from ops.dq_results group by run_id order by 2"""),
        "quarantine": _rows("select layer, source, reject_reason reason, records from quarantine.quarantine_summary order by records desc"),
        "failures": _rows("""select source, stage, attempt, error, occurred_at from ops.ingestion_failures order by occurred_at desc limit 50"""),
        "alerts": _rows("select created_at, component, severity, message from ops.alerts order by created_at desc limit 30"),
        "source_health": _rows("""select distinct on (source) source, available, latency_ms, checked_at
                                  from ops.source_health order by source, checked_at desc"""),
        "warehouse_counts": _rows("""select 'fact_sales' tbl, count(*) n from marts.fact_sales
                                     union all select 'fact_inventory', count(*) from marts.fact_inventory
                                     union all select 'fact_purchase_orders', count(*) from marts.fact_purchase_orders
                                     union all select 'fact_shipments', count(*) from marts.fact_shipments
                                     union all select 'dim_customer', count(*) from marts.dim_customer
                                     union all select 'dim_product', count(*) from marts.dim_product
                                     union all select 'dim_supplier', count(*) from marts.dim_supplier
                                     union all select 'dim_warehouse', count(*) from marts.dim_warehouse
                                     union all select 'dim_date', count(*) from marts.dim_date"""),
    }
    bench = ROOT / "benchmarks" / "results.json"
    data["benchmarks"] = json.loads(bench.read_text()) if bench.exists() else None
    manifest = settings.data_dir / "generated" / "manifest.json"
    data["generator_manifest"] = json.loads(manifest.read_text()) if manifest.exists() else None
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, separators=(",", ":"), default=str))
    return {"path": str(path), "bytes": path.stat().st_size}


if __name__ == "__main__":
    print(export())
