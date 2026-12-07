"""DAG 4: build the star schema (dimensions, SCD2, incremental facts, quarantine views),
run dbt tests on it, then run the full data quality suite and write the DQ report."""
from __future__ import annotations

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param

from retail_common import DEFAULT_ARGS, MARTS_DATASET, STAGING_DATASET, pipeline_run_id


@dag(
    dag_id="retail_warehouse_load",
    schedule=[STAGING_DATASET],
    start_date=pendulum.datetime(2026, 6, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 2},
    params={"full_refresh": Param(False, type="boolean")},
    tags=["retail", "dbt", "warehouse"],
    doc_md=__doc__,
)
def retail_warehouse_load():
    @task
    def build_dimensions(**ctx):
        from ingestion import run_context as _rc
        _rc.start_run("warehouse_load", "airflow", pipeline_run_id("retail_warehouse_load", ctx["run_id"]))
        from transformations.dbt_runner import run_dbt
        # cautious: relationship tests from facts to these dimensions run with the facts, not here
        # (on a fresh warehouse the facts do not exist yet)
        args = ["build", "--select", "dim_date", "dim_warehouse", "dim_supplier", "dim_customer", "dim_product",
                "--indirect-selection", "cautious"]
        return run_dbt(args, pipeline_run_id("retail_warehouse_load", ctx["run_id"]))["seconds"]

    @task
    def build_facts(**ctx):
        from transformations.dbt_runner import run_dbt
        args = ["build", "--select", "marts", "quarantine", "--exclude", "dim_date", "dim_warehouse", "dim_supplier",
                "dim_customer", "dim_product"]
        if ctx["params"].get("full_refresh"):
            args.append("--full-refresh")
        return run_dbt(args, pipeline_run_id("retail_warehouse_load", ctx["run_id"]))["seconds"]

    @task(outlets=[MARTS_DATASET])
    def data_quality(**ctx):
        from ingestion import run_context as rc
        from quality_checks.checks import run_checks
        run_id = pipeline_run_id("retail_warehouse_load", ctx["run_id"])
        summary = run_checks(run_id, strict=True)["summary"]
        rc.finish_run(run_id, "success")
        return summary

    build_dimensions() >> build_facts() >> data_quality()


retail_warehouse_load()
