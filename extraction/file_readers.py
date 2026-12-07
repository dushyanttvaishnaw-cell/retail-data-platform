"""Readers for the file-based sources. Every value is returned as text exactly as found
(no cleaning): cleaning happens later in dbt so the raw layer stays faithful."""
from __future__ import annotations

import csv
import json
from datetime import date, datetime
from pathlib import Path

from openpyxl import load_workbook


def _text(v) -> str | None:
    if v is None or v == "":
        return None
    if isinstance(v, datetime):
        return v.strftime("%Y-%m-%d %H:%M:%S") if (v.hour or v.minute or v.second) else v.strftime("%Y-%m-%d")
    if isinstance(v, date):
        return v.isoformat()
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v)


def read_csv(path: Path, expected: list[str]) -> tuple[list[dict], list[tuple[int, str, dict]]]:
    """Returns (rows, bad_rows). A row is bad if its column count does not match the header."""
    rows, bad = [], []
    with open(path, newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        header = [h.strip() for h in next(reader)]
        missing = set(expected) - set(header)
        if missing:
            raise ValueError(f"{path.name}: missing columns {sorted(missing)}")
        for i, values in enumerate(reader, start=2):
            if len(values) != len(header):
                bad.append((i, f"expected {len(header)} columns, got {len(values)}", {"values": values}))
                continue
            rec = dict(zip(header, values))
            rows.append({**{k: _text(rec.get(k)) for k in expected}, "_row_number": i})
    return rows, bad


def read_excel(path: Path, expected: list[str], sheet: str | None = None) -> tuple[list[dict], str]:
    wb = load_workbook(path, read_only=True, data_only=True)
    ws = wb[sheet] if sheet else wb.worksheets[0]
    it = ws.iter_rows(values_only=True)
    header = [str(h).strip() if h is not None else "" for h in next(it)]
    missing = set(expected) - set(header)
    if missing:
        raise ValueError(f"{path.name}: missing columns {sorted(missing)}")
    rows = []
    for i, values in enumerate(it, start=2):
        if values is None or all(v is None for v in values):
            continue
        rec = dict(zip(header, values))
        rows.append({**{k: _text(rec.get(k)) for k in expected}, "_row_number": i})
    name = ws.title
    wb.close()
    return rows, name


def read_shipments_json(path: Path) -> tuple[str, list[dict]]:
    doc = json.loads(path.read_text())
    if "shipments" not in doc:
        raise ValueError(f"{path.name}: no 'shipments' key")
    return doc.get("carrier"), doc["shipments"]
