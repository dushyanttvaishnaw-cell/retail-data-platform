"""Run the whole pipeline once without Airflow (same functions the DAGs call):
ingest -> dbt build -> data quality -> monitoring report.

    python -m scripts.run_pipeline                    # incremental run
    python -m scripts.run_pipeline --full-refresh     # rebuild incremental models from raw
"""
from __future__ import annotations

import argparse
import json

from ingestion import run_context as rc
from ingestion.run import run as run_ingestion
from monitoring.report import build_monitoring_report
from quality_checks.checks import run_checks
from transformations.dbt_runner import run_dbt


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--full-refresh", action="store_true")
    a = ap.parse_args()
    ing = run_ingestion(trigger_type="script")
    run_id = rc.start_run("transform", "script")
    try:
        run_dbt(["seed"], run_id)
        run_dbt(["build"] + (["--full-refresh"] if a.full_refresh else []), run_id)
        rc.finish_run(run_id, "success")
    except Exception as e:
        rc.finish_run(run_id, "failed", str(e)[:1000])
        raise
    dq = run_checks()
    mon = build_monitoring_report()
    print(json.dumps({"ingestion": ing, "dq": dq["summary"], "monitoring": mon["headline"]}, indent=2, default=str))


if __name__ == "__main__":
    main()
