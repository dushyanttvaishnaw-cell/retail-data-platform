"""Publish a generated drop into the SIMULATED source systems.

  * sales API:   appends the drop's order documents to data/api_store/orders.jsonl
  * CRM:         upserts the drop's customers into the crm_source Postgres database
  * file drops:  copies inventory CSVs, ERP Excel files, product files and carrier
                 JSON files into data/landing/<source>/ (like an SFTP landing zone)

    python -m sources.publish --drop 1
    python -m sources.publish --reset          # empty every source system
"""
from __future__ import annotations

import argparse
import csv
import shutil

from common.config import settings
from common.db import connect
from common.logging_utils import get_logger, kv

log = get_logger("publish")
GENERATED = settings.data_dir / "generated"
API_STORE = settings.data_dir / "api_store" / "orders.jsonl"
FILE_SOURCES = ["inventory", "erp", "products", "logistics"]


def reset() -> None:
    if API_STORE.exists():
        API_STORE.unlink()
    shutil.rmtree(settings.landing_dir, ignore_errors=True)
    with connect(settings.crm_db) as conn, conn.cursor() as cur:
        cur.execute("TRUNCATE crm.customers")
    log.info("all simulated sources reset")


def publish(drop: int) -> dict:
    src = GENERATED / f"drop_{drop}"
    if not src.exists():
        raise SystemExit(f"{src} not found: run python -m sources.generator.generate first")
    stats = {}
    API_STORE.parent.mkdir(parents=True, exist_ok=True)
    with open(src / "sales_api" / "orders.jsonl") as f_in, open(API_STORE, "a") as f_out:
        n = 0
        for line in f_in:
            f_out.write(line)
            n += 1
    stats["api_documents"] = n

    with open(src / "crm" / "customers.csv", newline="") as f:
        rows = list(csv.DictReader(f))
    cols = ["customer_id", "first_name", "last_name", "email", "phone", "city", "state", "region", "segment", "created_at", "updated_at"]
    with connect(settings.crm_db) as conn, conn.cursor() as cur:
        cur.executemany(
            f"""INSERT INTO crm.customers ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))})
                ON CONFLICT (customer_id) DO UPDATE SET {', '.join(f'{c}=EXCLUDED.{c}' for c in cols[1:])}""",
            [[r[c] or None for c in cols] for r in rows])
    stats["crm_upserts"] = len(rows)

    files = 0
    for source in FILE_SOURCES:
        for path in (src / source).rglob("*"):
            if path.is_file():
                dest = settings.landing_dir / source / path.relative_to(src / source)
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(path, dest)
                files += 1
    stats["landing_files"] = files
    log.info("published drop %s %s", drop, kv(**stats))
    return stats


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--drop", type=int, choices=[1, 2])
    ap.add_argument("--reset", action="store_true")
    a = ap.parse_args()
    if a.reset:
        reset()
    if a.drop:
        publish(a.drop)


if __name__ == "__main__":
    main()
