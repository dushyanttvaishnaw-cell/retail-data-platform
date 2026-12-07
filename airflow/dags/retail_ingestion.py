"""DAG 1: ingest every source into the raw layer (incremental, watermark / file-hash based).

Backfill / re-pull: trigger with conf {"reset_watermark": {"sales_api": "2026-05-01T00:00:00Z"}} to
re-read a window from an API or CRM source; staging deduplicates anything read twice.
"""
from __future__ import annotations

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.utils.trigger_rule import TriggerRule

from retail_common import DEFAULT_ARGS, RAW_DATASET, pipeline_run_id

SOURCES = ["sales_api", "crm", "inventory", "erp", "products", "logistics"]


@dag(
    dag_id="retail_ingestion",
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2026, 6, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"reset_watermark": Param({}, type="object", description="source -> watermark to restart from")},
    tags=["retail", "ingestion"],
    doc_md=__doc__,
)
def retail_ingestion():
    @task
    def start_run(**ctx) -> str:
        from common.db import connect
        from ingestion import run_context as rc
        run_id = rc.start_run("ingestion", "airflow", pipeline_run_id("retail_ingestion", ctx["run_id"]))
        for source, value in (ctx["params"].get("reset_watermark") or {}).items():
            with connect() as conn, conn.cursor() as cur:
                rc.set_watermark(cur, source, value, run_id)
        return run_id

    @task
    def check_sources(pipeline_run: str) -> dict:
        from ingestion.sources import check_source_health
        return check_source_health(pipeline_run)

    @task(retries=5)
    def ingest(source: str, pipeline_run: str, health: dict) -> dict:
        from airflow.exceptions import AirflowSkipException
        from ingestion.sources import INGESTORS
        if not health.get(source, False):
            raise RuntimeError(f"source {source} is unavailable")      # retried, then alerts
        stats = INGESTORS[source](pipeline_run)
        if stats.records_extracted == 0:
            raise AirflowSkipException(f"no new data for {source}")
        return {"loaded": stats.records_loaded, "rejected": stats.records_rejected}

    @task(trigger_rule=TriggerRule.ALL_DONE, outlets=[RAW_DATASET])
    def finish_run(pipeline_run: str, **ctx):
        from ingestion import run_context as rc
        failed = [ti.task_id for ti in ctx["dag_run"].get_task_instances() if ti.state in ("failed", "upstream_failed")]
        rc.finish_run(pipeline_run, "failed" if failed else "success", f"failed tasks: {failed}" if failed else None)
        if failed:
            raise RuntimeError(f"ingestion failed for {failed}")

    pipeline_run = start_run()
    health = check_sources(pipeline_run)
    loads = [ingest.override(task_id=f"ingest_{s}")(s, pipeline_run, health) for s in SOURCES]
    loads >> finish_run(pipeline_run)


retail_ingestion()
