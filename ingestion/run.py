"""Run ingestion for some or all sources.

    python -m ingestion.run                      # all sources
    python -m ingestion.run --sources sales_api crm
"""
from __future__ import annotations

import argparse
import sys

from common.logging_utils import get_logger
from ingestion import run_context as rc
from ingestion.sources import INGESTORS, check_source_health

log = get_logger("ingestion.run")


def run(sources: list[str] | None = None, trigger_type: str = "manual", run_id: str | None = None) -> dict:
    sources = sources or list(INGESTORS)
    run_id = rc.start_run("ingestion", trigger_type, run_id)
    health = check_source_health(run_id)
    results, failed = {}, []
    for name in sources:
        if not health.get(name, True):
            failed.append(name)
            continue
        try:
            results[name] = INGESTORS[name](run_id)
        except Exception as e:   # noqa: BLE001 - keep loading the other sources, fail the run at the end
            failed.append(name)
            rc.log_failure(run_id, name, "task", f"{type(e).__name__}: {e}")
            rc.raise_alert(run_id, f"ingest_{name}", "error", f"ingestion failed: {e}")
    status = "failed" if failed else "success"
    rc.finish_run(run_id, status, f"failed sources: {failed}" if failed else None)
    return {"run_id": run_id, "status": status, "failed": failed,
            "loaded": {k: v.records_loaded for k, v in results.items()},
            "rejected": {k: v.records_rejected for k, v in results.items()}}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sources", nargs="*", choices=list(INGESTORS))
    a = ap.parse_args()
    out = run(a.sources)
    print(out)
    sys.exit(0 if out["status"] == "success" else 1)


if __name__ == "__main__":
    main()
