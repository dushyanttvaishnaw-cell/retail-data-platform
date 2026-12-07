"""DAG 5: refresh the reporting views, the monitoring report and the dashboard data file."""
from __future__ import annotations

import pendulum
from airflow.decorators import dag, task

from retail_common import DEFAULT_ARGS, MARTS_DATASET, REPORTING_DATASET, pipeline_run_id


@dag(
    dag_id="retail_reporting_refresh",
    schedule=[MARTS_DATASET],
    start_date=pendulum.datetime(2026, 6, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 1},
    tags=["retail", "reporting"],
    doc_md=__doc__,
)
def retail_reporting_refresh():
    @task
    def refresh_reporting_views(**ctx):
        from ingestion import run_context as _rc
        _rc.start_run("reporting", "airflow", pipeline_run_id("retail_reporting_refresh", ctx["run_id"]))
        from transformations.dbt_runner import run_dbt
        return run_dbt(["run", "--select", "reporting"], pipeline_run_id("retail_reporting_refresh", ctx["run_id"]))["seconds"]

    @task
    def monitoring_report():
        from monitoring.report import build_monitoring_report
        return build_monitoring_report()["headline"]

    @task(outlets=[REPORTING_DATASET])
    def export_dashboard_data(**ctx):
        from dashboards.export_data import export
        from ingestion import run_context as rc
        rc.finish_run(pipeline_run_id("retail_reporting_refresh", ctx["run_id"]), "success")
        return export()

    refresh_reporting_views() >> monitoring_report() >> export_dashboard_data()


retail_reporting_refresh()
