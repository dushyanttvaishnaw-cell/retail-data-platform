"""Data quality checks run after every load.

Each check is a SQL query returning one number: the count of rows that FAIL the rule.
Results go to ops.dq_results; a Markdown + JSON report is written to reports/dq/.
'error' checks that fail raise an alert (and fail the Airflow task when strict=True).

    python -m quality_checks.checks            # run all checks, write report
"""
from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from datetime import datetime, timezone

from common.config import settings
from common.db import connect
from common.logging_utils import get_logger
from ingestion import run_context as rc

log = get_logger("dq")


@dataclass(frozen=True)
class Check:
    name: str
    layer: str
    severity: str          # error | warn
    sql: str               # returns a single integer: failing rows
    description: str
    threshold: int = 0     # fail when result > threshold


CHECKS: list[Check] = [
    # ---------------------------------------------------------------- ingestion / raw
    Check("ingestion_failed_tasks_last_run", "ingestion", "error",
          """select count(*) from ops.task_runs where status = 'failed'
             and run_id = (select run_id from ops.pipeline_runs where pipeline = 'ingestion' order by started_at desc limit 1)""",
          "Ingestion tasks that failed in the latest ingestion run"),
    Check("raw_records_missing_primary_key", "raw", "warn",
          "select count(*) from ops.quarantine where reason like 'missing%'",
          "Source records without a primary key (quarantined at ingestion, never loaded to raw)"),
    Check("raw_duplicate_api_documents", "raw", "warn",
          """select coalesce(sum(n - 1), 0) from (select count(*) n from raw.sales_orders
             group by order_id, source_updated_at having count(*) > 1) d""",
          "Identical order documents delivered more than once by the API (deduplicated in staging)"),
    # ---------------------------------------------------------------- duplicates and keys
    Check("fact_sales_duplicate_order_lines", "marts", "error",
          "select count(*) - count(distinct order_line_id) from marts.fact_sales",
          "Order lines present more than once in fact_sales"),
    Check("fact_shipments_duplicate_tracking", "marts", "error",
          "select count(*) - count(distinct tracking_number) from marts.fact_shipments",
          "Tracking numbers present more than once in fact_shipments"),
    Check("fact_po_duplicate_po_numbers", "marts", "error",
          "select count(*) - count(distinct po_number) from marts.fact_purchase_orders",
          "Purchase orders present more than once"),
    Check("null_primary_keys", "marts", "error",
          """select (select count(*) from marts.fact_sales where sales_key is null)
                  + (select count(*) from marts.fact_inventory where inventory_key is null)
                  + (select count(*) from marts.fact_purchase_orders where purchase_order_key is null)
                  + (select count(*) from marts.fact_shipments where shipment_key is null)
                  + (select count(*) from marts.dim_customer where customer_key is null)
                  + (select count(*) from marts.dim_product where product_key is null)""",
          "Null surrogate keys in any fact or dimension"),
    # ---------------------------------------------------------------- referential integrity
    Check("orphan_fact_sales_dimension_keys", "marts", "error",
          """select count(*) from marts.fact_sales f
             left join marts.dim_customer c on c.customer_key = f.customer_key
             left join marts.dim_product p on p.product_key = f.product_key
             left join marts.dim_date d on d.date_key = f.order_date_key
             where c.customer_key is null or p.product_key is null or d.date_key is null""",
          "fact_sales rows whose customer, product or date key has no dimension row"),
    Check("orphan_shipments_without_order", "transform", "warn",
          "select count(*) from quarantine.q_shipments where reject_reason = 'order does not exist'",
          "Shipments referencing an order the sales API has not delivered (quarantined; resolves if the order arrives late)"),
    Check("unresolved_customers_share_pct", "transform", "warn",
          """select round(100.0 * count(*) filter (where customer_key = -1) / nullif(count(*), 0))
             from marts.fact_sales""",
          "Percent of order lines that could not be matched to a CRM customer (guest checkouts)", threshold=5),
    # ---------------------------------------------------------------- invalid values
    Check("invalid_product_ids", "marts", "error",
          "select count(*) from marts.dim_product where sku !~ '^[A-Z]{2}-[0-9]{5}$'",
          "SKUs not in the standard XX-00000 format"),
    Check("invalid_customer_ids", "marts", "error",
          "select count(*) from marts.dim_customer where customer_key <> -1 and customer_id !~ '^C[0-9]{6,7}$'",
          "Customer ids not in the CRM format"),
    Check("negative_inventory_in_fact", "marts", "error",
          "select count(*) from marts.fact_inventory where qty_on_hand < 0 or qty_reserved < 0",
          "Negative stock quantities that reached the fact table"),
    Check("negative_inventory_rejected", "transform", "warn",
          "select count(*) from quarantine.q_inventory where reject_reason = 'negative quantity on hand'",
          "Negative stock rows received from warehouses (quarantined)"),
    Check("invalid_dates_in_facts", "marts", "error",
          """select (select count(*) from marts.fact_sales where order_ts::date > current_date or order_ts < '2024-01-01')
                  + (select count(*) from marts.fact_shipments where delivered_at < shipped_at)
                  + (select count(*) from marts.fact_purchase_orders where received_date < order_date)""",
          "Future, too-old or out-of-order dates in fact tables"),
    Check("future_dated_orders_rejected", "transform", "warn",
          "select count(distinct order_id) from quarantine.q_sales_lines where reject_reason = 'order date in the future'",
          "Orders with an impossible future order date (quarantined)"),
    # ---------------------------------------------------------------- reconciliation
    Check("sales_line_reconciliation", "marts", "error",
          """select abs((select count(*) from staging.stg_sales_order_lines)
                      - (select count(*) from marts.fact_sales) - (select count(*) from quarantine.q_sales_lines))""",
          "Staged order lines minus (loaded + quarantined) lines; must be 0"),
    Check("sales_amount_reconciliation_cents", "marts", "error",
          """select round(abs(
                 (select coalesce(sum(quantity * unit_price_local), 0) from intermediate.int_sales_lines_validated where reject_reason is null)
               - (select coalesce(sum(quantity * unit_price_local), 0) from marts.fact_sales)) * 100)""",
          "Difference in cents between source and fact gross sales (local currency)"),
    Check("po_reconciliation", "marts", "error",
          """select abs((select count(*) from staging.stg_purchase_orders)
                      - (select count(*) from marts.fact_purchase_orders) - (select count(*) from quarantine.q_purchase_orders))""",
          "Staged POs minus (loaded + quarantined) POs; must be 0"),
    # ---------------------------------------------------------------- completeness
    Check("missing_shipments_for_shipped_orders", "marts", "warn",
          """select count(distinct f.order_id) from marts.fact_sales f
             left join marts.fact_shipments s on s.order_id = f.order_id
             where f.fulfillment_type = 'ship' and f.order_status in ('completed', 'shipped', 'returned')
               and f.order_ts < (select max(order_ts) from marts.fact_sales) - interval '14 days'
               and s.order_id is null""",
          "Shipped orders older than 14 days with no carrier shipment record"),
    Check("scd2_customers_not_one_current_version", "marts", "error",
          """select count(*) from (select customer_id from marts.dim_customer group by customer_id
             having count(*) filter (where is_current) <> 1) d""",
          "Customers without exactly one current SCD2 version"),
    Check("scd2_products_not_one_current_version", "marts", "error",
          """select count(*) from (select sku from marts.dim_product group by sku
             having count(*) filter (where is_current) <> 1) d""",
          "Products without exactly one current SCD2 version"),
    Check("rejected_record_rate_pct_x100", "transform", "warn",
          """select round(10000.0 * (select coalesce(sum(records), 0) from quarantine.quarantine_summary)
             / nullif((select count(*) from raw.sales_orders) + (select count(*) from raw.inventory_snapshots)
                    + (select count(*) from raw.purchase_orders) + (select count(*) from raw.shipments), 0))""",
          "Rejected records as percent x100 of all raw records (warn above 2.00%)", threshold=200),
]


def run_checks(run_id: str | None = None, strict: bool = False) -> dict:
    run_id = run_id or rc.new_run_id("dq")
    results = []
    with connect() as conn, conn.cursor() as cur:
        for c in CHECKS:
            try:
                cur.execute(c.sql)
                value = int(cur.fetchone()[0] or 0)
                status = "fail" if value > c.threshold else "pass"
                details = c.description
            except Exception as e:   # noqa: BLE001 - a broken check is itself a failure
                conn.rollback()
                value, status, details = -1, "fail", f"check could not run: {e}"
            results.append({"check_name": c.name, "layer": c.layer, "severity": c.severity, "status": status,
                            "failed_rows": value, "threshold": c.threshold, "details": details})
            cur.execute("""INSERT INTO ops.dq_results (run_id, check_name, layer, severity, status, failed_rows, details)
                           VALUES (%s,%s,%s,%s,%s,%s,%s)""", (run_id, c.name, c.layer, c.severity, status, value, details))
        cur.execute("select layer, source, reject_reason, records from quarantine.quarantine_summary order by records desc")
        quarantine = [dict(zip(["layer", "source", "reason", "records"], r)) for r in cur.fetchall()]
    errors = [r for r in results if r["status"] == "fail" and r["severity"] == "error"]
    warns = [r for r in results if r["status"] == "fail" and r["severity"] == "warn"]
    report = {"run_id": run_id, "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "checks": results, "quarantine": quarantine,
              "summary": {"checks": len(results), "passed": sum(r["status"] == "pass" for r in results),
                          "failed_error": len(errors), "failed_warn": len(warns)}}
    write_report(report)
    if errors:
        rc.raise_alert(run_id, "data_quality", "error",
                       f"{len(errors)} error-level DQ check(s) failed: {', '.join(r['check_name'] for r in errors)}")
        if strict:
            raise RuntimeError(f"DQ failed: {[r['check_name'] for r in errors]}")
    log.info("DQ done: %s", report["summary"])
    return report


def write_report(report: dict) -> None:
    out = settings.reports_dir / "dq"
    out.mkdir(parents=True, exist_ok=True)
    (out / "dq_report_latest.json").write_text(json.dumps(report, indent=2, default=str))
    s = report["summary"]
    lines = [f"# Data Quality Report", "",
             f"Run `{report['run_id']}` at {report['generated_at']}  ", "",
             f"**{s['passed']} of {s['checks']} checks passed.** Error-level failures: {s['failed_error']}. Warnings: {s['failed_warn']}.", "",
             "| Check | Layer | Severity | Status | Failing rows | Description |", "|---|---|---|---|---|---|"]
    for r in report["checks"]:
        icon = "PASS" if r["status"] == "pass" else ("FAIL" if r["severity"] == "error" else "WARN")
        lines.append(f"| {r['check_name']} | {r['layer']} | {r['severity']} | {icon} | {r['failed_rows']} | {r['details']} |")
    lines += ["", "## Quarantined records", "", "| Layer | Source | Reason | Records |", "|---|---|---|---|"]
    lines += [f"| {q['layer']} | {q['source']} | {q['reason']} | {q['records']} |" for q in report["quarantine"]]
    (out / "dq_report_latest.md").write_text("\n".join(lines) + "\n")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--strict", action="store_true", help="exit non-zero when an error-level check fails")
    a = ap.parse_args()
    run_checks(strict=a.strict)


if __name__ == "__main__":
    main()
