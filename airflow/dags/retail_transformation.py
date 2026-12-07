"""DAG 3: dbt staging + intermediate layers (cleaning, standardisation, identity resolution,
business rules). Trigger with conf {"full_refresh": true} to rebuild from raw."""
from __future__ import annotations

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param

from retail_common import DEFAULT_ARGS, STAGING_DATASET, VALIDATED_DATASET, pipeline_run_id


@dag(
    dag_id="retail_transformation",
    schedule=[VALIDATED_DATASET],
    start_date=pendulum.datetime(2026, 6, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 2},
    params={"full_refresh": Param(False, type="boolean")},
    tags=["retail", "dbt"],
    doc_md=__doc__,
)
def retail_transformation():
    @task
    def dbt_seed(**ctx):
        from transformations.dbt_runner import run_dbt
        return run_dbt(["seed"], pipeline_run_id("retail_transformation", ctx["run_id"]))["seconds"]

    @task(outlets=[STAGING_DATASET])
    def dbt_build_staging(**ctx):
        from ingestion import run_context as rc
        from transformations.dbt_runner import run_dbt
        run_id = rc.start_run("transform", "airflow", pipeline_run_id("retail_transformation", ctx["run_id"]))
        try:
            # cautious: skip tests that also depend on marts (they run in the warehouse load DAG)
            args = ["build", "--select", "staging", "intermediate", "--indirect-selection", "cautious"]
            if ctx["params"].get("full_refresh"):
                args.append("--full-refresh")
            out = run_dbt(args, run_id)
            rc.finish_run(run_id, "success")
            return out["seconds"]
        except Exception as e:
            rc.finish_run(run_id, "failed", str(e)[:1000])
            raise

    dbt_seed() >> dbt_build_staging()


retail_transformation()
