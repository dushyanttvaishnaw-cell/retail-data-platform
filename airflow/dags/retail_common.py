"""Shared settings and callbacks for the retail platform DAGs."""
from __future__ import annotations

import sys
from datetime import timedelta
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parents[2]
if str(PROJECT_DIR) not in sys.path:          # make the project packages importable from the DAG folder
    sys.path.insert(0, str(PROJECT_DIR))

from airflow.datasets import Dataset  # noqa: E402

RAW_DATASET = Dataset("postgres://warehouse/retail_dw/raw")
VALIDATED_DATASET = Dataset("postgres://warehouse/retail_dw/raw_validated")
STAGING_DATASET = Dataset("postgres://warehouse/retail_dw/staging")
MARTS_DATASET = Dataset("postgres://warehouse/retail_dw/marts")
REPORTING_DATASET = Dataset("postgres://warehouse/retail_dw/reporting")


def alert_on_failure(context) -> None:
    """on_failure_callback: store an alert row (and post to the webhook if configured)."""
    from ingestion.run_context import finish_run, raise_alert
    ti = context["task_instance"]
    raise_alert(context.get("run_id"), f"{ti.dag_id}.{ti.task_id}", "error",
                f"task failed after {ti.try_number} attempt(s): {context.get('exception')}")
    # close the ops.pipeline_runs row for this DAG run, if the DAG keeps one
    finish_run(pipeline_run_id(ti.dag_id, context["run_id"]), "failed", f"{ti.task_id}: {context.get('exception')}"[:1000])


def alert_on_retry(context) -> None:
    from ingestion.run_context import raise_alert
    ti = context["task_instance"]
    raise_alert(context.get("run_id"), f"{ti.dag_id}.{ti.task_id}", "warn",
                f"task retrying (attempt {ti.try_number}): {context.get('exception')}")


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "on_failure_callback": alert_on_failure,
    "on_retry_callback": alert_on_retry,
}


def pipeline_run_id(dag_id: str, airflow_run_id: str) -> str:
    return f"{dag_id}__{airflow_run_id}"
