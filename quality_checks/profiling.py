"""Pandas profile of the raw layer: null rates, distinct counts and date-format mix per column.

The date-format detection has two implementations so the benchmark can compare them:
  * detect_formats_vectorized  - pandas str.match once per pattern over the whole column
  * detect_formats_rowwise     - Series.apply with precompiled regexes that stop at the first match
The benchmark showed the row-wise version is faster here (7 full-column regex passes cost more than
one early-exit pass), so profile() uses detect_formats_rowwise. See benchmarks/results.md.

    python -m quality_checks.profiling
"""
from __future__ import annotations

import json
import re
import warnings
from datetime import datetime

import pandas as pd

from common.config import settings
from common.db import connect

DATE_PATTERNS = {
    "iso_datetime": r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}",
    "iso_date": r"^\d{4}-\d{2}-\d{2}$",
    "slash_ymd": r"^\d{4}/\d{2}/\d{2}",
    "us_mdy": r"^\d{1,2}/\d{1,2}/\d{4}",
    "dd_mon_yyyy": r"^\d{1,2}-[A-Za-z]{3}-\d{4}$",
    "yyyymmdd": r"^\d{8}$",
    "epoch": r"^\d{9,11}$",
}
RAW_DATE_COLUMNS = {
    "raw.inventory_snapshots": ["snapshot_date"],
    "raw.purchase_orders": ["order_date", "expected_date", "received_date", "last_modified"],
    "raw.product_price_updates": ["effective_date"],
}


def detect_formats_vectorized(s: pd.Series) -> dict:
    s = s.dropna().astype(str).str.strip()
    remaining = pd.Series(True, index=s.index)
    out = {}
    for name, pat in DATE_PATTERNS.items():
        hit = remaining & s.str.match(pat)
        out[name] = int(hit.sum())
        remaining &= ~hit
    out["unrecognised"] = int(remaining.sum())
    return {k: v for k, v in out.items() if v}


_COMPILED = [(n, re.compile(p)) for n, p in DATE_PATTERNS.items()]


def _classify(value) -> str:
    v = str(value).strip()
    for name, rx in _COMPILED:
        if rx.match(v):
            return name
    return "unrecognised"


def detect_formats_rowwise(s: pd.Series) -> dict:
    counts = s.dropna().apply(_classify).value_counts()
    return {k: int(v) for k, v in counts.items()}


def read_table(table: str, columns: list[str] | None = None) -> pd.DataFrame:
    cols = ", ".join(columns) if columns else "*"
    with connect() as conn, warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)       # pandas prefers SQLAlchemy; a DBAPI connection is fine here
        return pd.read_sql(f"select {cols} from {table}", conn)


def profile() -> dict:
    report = {"generated_at": datetime.utcnow().isoformat(timespec="seconds"), "tables": {}}
    tables = ["raw.sales_orders", "raw.crm_customers", "raw.inventory_snapshots", "raw.purchase_orders",
              "raw.suppliers", "raw.shipments", "raw.product_catalog", "raw.product_price_updates"]
    for t in tables:
        df = read_table(t)
        df = df[[c for c in df.columns if not c.startswith("_") and c not in ("raw_id", "payload")]]
        cols = {c: {"null_pct": round(100 * float(df[c].isna().mean()), 2) if len(df) else 0.0,
                    "distinct": int(df[c].nunique())} for c in df.columns}
        for c in RAW_DATE_COLUMNS.get(t, []):
            cols[c]["date_formats"] = detect_formats_rowwise(df[c])
        report["tables"][t] = {"rows": int(len(df)), "duplicate_rows": int(df.duplicated().sum()), "columns": cols}
    out = settings.reports_dir / "profiling"
    out.mkdir(parents=True, exist_ok=True)
    (out / "raw_profile.json").write_text(json.dumps(report, indent=2))
    return report


if __name__ == "__main__":
    r = profile()
    for t, v in r["tables"].items():
        print(f"{t}: {v['rows']} rows, {v['duplicate_rows']} duplicate rows")
