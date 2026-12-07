"""DAG 2: validate the raw layer after ingestion (source freshness + raw-level checks).
Runs whenever the ingestion DAG updates the raw dataset."""
from __future__ import annotations

import pendulum
from airflow.decorators import dag, task

from retail_common import DEFAULT_ARGS, RAW_DATASET, VALIDATED_DATASET, pipeline_run_id


@dag(
    dag_id="retail_validation",
    schedule=[RAW_DATASET],
    start_date=pendulum.datetime(2026, 6, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 1},
    tags=["retail", "quality"],
    doc_md=__doc__,
)
def retail_validation():
    @task
    def raw_checks(**ctx) -> dict:
        from ingestion import run_context as _rc
        _rc.start_run("validation", "airflow", pipeline_run_id("retail_validation", ctx["run_id"]))
        from common.db import fetch_value
        from ingestion import run_context as rc
        run_id = pipeline_run_id("retail_validation", ctx["run_id"])
        failed = fetch_value("""select count(*) from ops.task_runs where status = 'failed' and run_id =
                                (select run_id from ops.pipeline_runs where pipeline='ingestion' order by started_at desc limit 1)""")
        empty = fetch_value("""select count(*) from (values ('sales_orders'), ('crm_customers'), ('inventory_snapshots'),
                               ('purchase_orders'), ('shipments'), ('product_catalog')) t(n)
                               where not exists (select 1 from information_schema.tables where table_schema='raw' and table_name=t.n)""")
        if failed or empty:
            rc.raise_alert(run_id, "retail_validation", "error", f"raw layer invalid: failed_tasks={failed}, missing_tables={empty}")
            raise RuntimeError("raw layer failed validation")
        return {"failed_ingestion_tasks": failed}

    @task(outlets=[VALIDATED_DATASET])
    def source_freshness(**ctx) -> float:
        from ingestion import run_context as rc
        from transformations.dbt_runner import run_dbt
        run_id = pipeline_run_id("retail_validation", ctx["run_id"])
        out = run_dbt(["test", "--select", "source:*"], run_id)
        rc.finish_run(run_id, "success")
        return out["seconds"]

    raw_checks() >> source_freshness()


retail_validation()
