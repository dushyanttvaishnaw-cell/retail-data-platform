"""One ingestion function per source system. Each one is incremental and idempotent:

  sales_api   watermark = max(updated_at) already loaded; asks the API for newer documents
  crm         watermark = max(updated_at) already loaded; queries the CRM database
  file drops  a file is loaded once per content hash (re-exports with changes load again)

Raw rows plus the new watermark / processed-file marker are committed in ONE transaction,
so a failed run leaves no partial data and can simply be re-run (see tests).
"""
from __future__ import annotations

import json
import time
from pathlib import Path

from common.config import settings
from common.db import connect, copy_rows
from common.logging_utils import get_logger
from extraction.file_readers import read_csv, read_excel, read_shipments_json
from extraction.sales_api_client import SalesApiClient
from ingestion import run_context as rc

log = get_logger("ingestion")

INVENTORY_COLS = ["snapshot_date", "warehouse_code", "sku", "qty_on_hand", "qty_reserved", "reorder_point", "unit_cost"]
SUPPLIER_COLS = ["supplier_id", "supplier_name", "country", "lead_time_days", "payment_terms", "rating"]
PO_COLS = ["po_number", "supplier_id", "item_code", "order_date", "expected_date", "received_date", "qty_ordered",
           "qty_received", "unit_cost", "currency", "status", "last_modified"]
PRODUCT_COLS = ["product_id", "sku", "product_name", "category", "subcategory", "brand", "supplier_id", "unit_cost",
                "list_price", "currency", "updated_at"]
PRICE_COLS = ["sku", "new_list_price", "new_unit_cost", "effective_date", "reason"]
CRM_COLS = ["customer_id", "first_name", "last_name", "email", "phone", "city", "state", "region", "segment", "created_at", "updated_at"]


def _load(cur, table: str, columns: list[str], rows: list[list], method: str = "copy") -> None:
    """COPY is the default. 'insert' (row by row) is kept for the benchmark comparison."""
    if not rows:
        return
    if method == "copy":
        copy_rows(cur, table, columns, rows)
    else:
        sql = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join(['%s'] * len(columns))})"
        for r in rows:
            cur.execute(sql, r)


# ----------------------------------------------------------------------------- sales API
def ingest_sales_api(run_id: str, page_size: int | None = None, load_method: str = "copy", client: SalesApiClient | None = None) -> rc.TaskStats:
    source = "sales_api"
    with rc.task_run(run_id, "ingest_sales_api", source) as stats:
        since = rc.get_watermark(source)
        client = client or SalesApiClient(
            settings.sales_api_url, page_size=page_size,
            on_failure=lambda attempt, err, ctx: rc.log_failure(run_id, source, "extract", err, attempt, ctx))
        res = client.fetch_updated_since(since)
        stats.api_calls = res.api_calls
        stats.records_extracted = len(res.documents)
        stats.extra = {"rate_limited": res.rate_limited, "retries": res.retries, "watermark_from": since}
        good, bad = [], []
        for doc, page in zip(res.documents, res.pages):
            if not doc.get("order_id"):
                bad.append((None, "missing order_id (primary key)", doc))
            elif not doc.get("updated_at"):
                bad.append((doc["order_id"], "missing updated_at", doc))
            else:
                good.append([doc["order_id"], doc["updated_at"], json.dumps(doc), page, run_id])
        with connect() as conn, conn.cursor() as cur:
            _load(cur, "raw.sales_orders", ["order_id", "source_updated_at", "payload", "_api_page", "_batch_id"], good, load_method)
            rc.quarantine(cur, run_id, source, bad)
            if res.documents:
                # watermark = newest updated_at seen (quarantined docs included, they will not get better by re-reading)
                new_wm = max(d["updated_at"] for d in res.documents if d.get("updated_at"))
                cur.execute("SELECT %s::timestamptz > %s::timestamptz", (new_wm, since))
                if cur.fetchone()[0]:
                    rc.set_watermark(cur, source, new_wm, run_id)
        stats.records_loaded = stats.records_inserted = len(good)
        stats.records_rejected = len(bad)
    return stats


# ----------------------------------------------------------------------------- CRM database
def ingest_crm(run_id: str) -> rc.TaskStats:
    source = "crm"
    with rc.task_run(run_id, "ingest_crm", source) as stats:
        since = rc.get_watermark(source, "1970-01-01 00:00:00")
        with connect(settings.crm_db) as conn, conn.cursor() as cur:
            cur.execute(f"SELECT {', '.join(CRM_COLS)} FROM crm.customers WHERE updated_at > %s ORDER BY updated_at", (since,))
            rows = cur.fetchall()
        stats.records_extracted = len(rows)
        good = [[None if v is None else str(v) for v in r] + [run_id] for r in rows if r[0]]
        bad = [(None, "missing customer_id", dict(zip(CRM_COLS, map(str, r)))) for r in rows if not r[0]]
        with connect() as conn, conn.cursor() as cur:
            _load(cur, "raw.crm_customers", CRM_COLS + ["_batch_id"], good)
            rc.quarantine(cur, run_id, source, bad)
            if rows:
                rc.set_watermark(cur, source, str(max(r[-1] for r in rows)), run_id)
        stats.records_loaded = stats.records_inserted = len(good)
        stats.records_rejected = len(bad)
    return stats


# ----------------------------------------------------------------------------- file sources
def _new_files(source: str, pattern: str) -> list[tuple[Path, str]]:
    root = settings.landing_dir
    seen = rc.processed_hashes(source)
    out = []
    for p in sorted(root.glob(pattern)):
        rel = str(p.relative_to(root))
        h = rc.file_sha256(p)
        if (rel, h) not in seen:
            out.append((p, h))
    return out


def _ingest_files(run_id: str, source: str, task: str, pattern: str, handler) -> rc.TaskStats:
    """Generic loop: one transaction per file, a bad file is logged and skipped (the rest still load)."""
    with rc.task_run(run_id, task, source) as stats:
        files = _new_files(source, pattern)
        stats.extra = {"files_new": len(files), "files_failed": 0}
        for path, h in files:
            rel = str(path.relative_to(settings.landing_dir))
            try:
                with connect() as conn, conn.cursor() as cur:
                    extracted, loaded, rejected = handler(cur, path, rel)
                    rc.mark_processed(cur, source, rel, h, loaded, run_id)
                stats.records_extracted += extracted
                stats.records_loaded += loaded
                stats.records_rejected += rejected
            except Exception as e:   # noqa: BLE001 - one bad file must not stop the others
                stats.extra["files_failed"] += 1
                rc.log_failure(run_id, source, "parse_or_load", f"{type(e).__name__}: {e}", context={"file": rel})
                log.error("file failed %s: %s", rel, e)
        stats.records_inserted = stats.records_loaded
        if stats.extra["files_failed"]:
            rc.raise_alert(run_id, task, "warn", f"{stats.extra['files_failed']} file(s) failed to load, see ops.ingestion_failures")
    return stats


def ingest_inventory(run_id: str) -> rc.TaskStats:
    def handler(cur, path, rel):
        rows, bad = read_csv(path, INVENTORY_COLS)
        data = [[r[c] for c in INVENTORY_COLS] + [rel, r["_row_number"], run_id] for r in rows]
        _load(cur, "raw.inventory_snapshots", INVENTORY_COLS + ["_source_file", "_row_number", "_batch_id"], data)
        rc.quarantine(cur, run_id, "inventory", [(f"{rel}:{i}", why, p) for i, why, p in bad])
        return len(rows) + len(bad), len(rows), len(bad)
    return _ingest_files(run_id, "inventory", "ingest_inventory", "inventory/*/*.csv", handler)


def ingest_erp(run_id: str) -> rc.TaskStats:
    def handler(cur, path, rel):
        if path.name.startswith("suppliers"):
            rows, sheet = read_excel(path, SUPPLIER_COLS)
            data = [[r[c] for c in SUPPLIER_COLS] + [rel, r["_row_number"], run_id] for r in rows]
            _load(cur, "raw.suppliers", SUPPLIER_COLS + ["_source_file", "_row_number", "_batch_id"], data)
        else:
            rows, sheet = read_excel(path, PO_COLS)
            data = [[r[c] for c in PO_COLS] + [rel, sheet, r["_row_number"], run_id] for r in rows]
            _load(cur, "raw.purchase_orders", PO_COLS + ["_source_file", "_sheet", "_row_number", "_batch_id"], data)
        return len(rows), len(rows), 0
    return _ingest_files(run_id, "erp", "ingest_erp", "erp/*.xlsx", handler)


def ingest_products(run_id: str) -> rc.TaskStats:
    def handler(cur, path, rel):
        if path.suffix == ".csv":
            rows, bad = read_csv(path, PRODUCT_COLS)
            data = [[r[c] for c in PRODUCT_COLS] + [rel, r["_row_number"], run_id] for r in rows]
            _load(cur, "raw.product_catalog", PRODUCT_COLS + ["_source_file", "_row_number", "_batch_id"], data)
            rc.quarantine(cur, run_id, "products", [(f"{rel}:{i}", why, p) for i, why, p in bad])
            return len(rows) + len(bad), len(rows), len(bad)
        rows, _ = read_excel(path, PRICE_COLS)
        data = [[r[c] for c in PRICE_COLS] + [rel, r["_row_number"], run_id] for r in rows]
        _load(cur, "raw.product_price_updates", PRICE_COLS + ["_source_file", "_row_number", "_batch_id"], data)
        return len(rows), len(rows), 0
    return _ingest_files(run_id, "products", "ingest_products", "products/*.*", handler)


def ingest_shipments(run_id: str) -> rc.TaskStats:
    def handler(cur, path, rel):
        carrier, recs = read_shipments_json(path)
        good = [[r["tracking_number"], carrier, json.dumps(r), rel, run_id] for r in recs if r.get("tracking_number")]
        bad = [(r.get("order_id"), "missing tracking_number", r) for r in recs if not r.get("tracking_number")]
        _load(cur, "raw.shipments", ["tracking_number", "carrier", "payload", "_source_file", "_batch_id"], good)
        rc.quarantine(cur, run_id, "logistics", bad)
        return len(recs), len(good), len(bad)
    return _ingest_files(run_id, "logistics", "ingest_shipments", "logistics/*/*.json", handler)


# ----------------------------------------------------------------------------- source health
def check_source_health(run_id: str) -> dict[str, bool]:
    """Probe every source before extracting; results go to ops.source_health."""
    import psycopg2
    results = {}
    checks = {
        "sales_api": lambda: SalesApiClient(settings.sales_api_url, timeout=5).health(),
        "crm": lambda: psycopg2.connect(settings.dsn(settings.crm_db), connect_timeout=5).close(),
        "inventory": lambda: _require_dir("inventory"),
        "erp": lambda: _require_dir("erp"),
        "products": lambda: _require_dir("products"),
        "logistics": lambda: _require_dir("logistics"),
    }
    for name, fn in checks.items():
        t0 = time.perf_counter()
        try:
            detail = fn()
            ok, detail = True, json.dumps(detail) if detail else "ok"
        except Exception as e:   # noqa: BLE001
            ok, detail = False, f"{type(e).__name__}: {e}"
        results[name] = ok
        with connect() as conn, conn.cursor() as cur:
            cur.execute("INSERT INTO ops.source_health (run_id, source, available, latency_ms, detail) VALUES (%s,%s,%s,%s,%s)",
                        (run_id, name, ok, round((time.perf_counter() - t0) * 1000, 1), detail[:500]))
        if not ok:
            rc.raise_alert(run_id, f"source:{name}", "error", f"source unavailable: {detail}")
    return results


def _require_dir(name: str) -> dict:
    d = settings.landing_dir / name
    if not d.is_dir():
        raise FileNotFoundError(f"landing folder {d} missing")
    return {"files": sum(1 for p in d.rglob("*") if p.is_file())}


INGESTORS = {
    "sales_api": ingest_sales_api,
    "crm": ingest_crm,
    "inventory": ingest_inventory,
    "erp": ingest_erp,
    "products": ingest_products,
    "logistics": ingest_shipments,
}
