"""Pipeline monitoring report built from the ops schema.

Tracks: run success rate, durations, throughput (records/minute), rejected-record rate,
API calls / rate limiting / retries, source availability and latency, data freshness,
DQ results over time and open alerts.

    python -m monitoring.report
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

from common.config import settings
from common.db import fetch_all
from common.logging_utils import get_logger

log = get_logger("monitoring")


def _q(sql: str) -> list[dict]:
    return fetch_all(sql)


def build_monitoring_report() -> dict:
    runs = _q("""select run_id, pipeline, trigger_type, status, started_at, finished_at, duration_s, error
                 from ops.pipeline_runs order by started_at""")
    ingestion = _q("""
        select r.run_id, r.status, r.started_at, r.duration_s,
               sum(t.records_extracted) as extracted, sum(t.records_loaded) as loaded,
               sum(t.records_rejected) as rejected, sum(t.api_calls) as api_calls,
               round(60 * sum(t.records_loaded) / nullif(sum(t.duration_s), 0)) as records_per_minute
        from ops.pipeline_runs r join ops.task_runs t on t.run_id = r.run_id
        where r.pipeline = 'ingestion'
        group by 1, 2, 3, 4 order by r.started_at""")
    by_source = _q("""
        select source, count(*) as task_runs,
               count(*) filter (where status = 'failed') as failed,
               sum(records_loaded) as loaded, sum(records_rejected) as rejected,
               round(100.0 * sum(records_rejected) / nullif(sum(records_extracted), 0), 3) as rejected_pct,
               round(avg(duration_s) filter (where records_loaded > 0), 3) as avg_seconds_when_loading
        from ops.task_runs where task_name like 'ingest_%' group by source order by source""")
    failures = _q("""select source, stage, count(*) as failures, max(occurred_at) as last_seen,
                            max(error) as example_error
                     from ops.ingestion_failures group by 1, 2 order by 3 desc""")
    health = _q("""select distinct on (source) source, available, latency_ms, checked_at, detail
                   from ops.source_health order by source, checked_at desc""")
    freshness = _q("""
        select 'sales_api' as source, max(source_updated_at::timestamptz) as newest_source_record, max(_ingested_at) as last_ingested
          from raw.sales_orders
        union all select 'crm', max(updated_at::timestamp)::timestamptz, max(_ingested_at) from raw.crm_customers
        union all select 'inventory', null, max(_ingested_at) from raw.inventory_snapshots
        union all select 'erp', null, max(_ingested_at) from raw.purchase_orders
        union all select 'logistics', null, max(_ingested_at) from raw.shipments""")
    dq_trend = _q("""select run_id, min(checked_at) as checked_at, count(*) as checks,
                            count(*) filter (where status = 'pass') as passed,
                            count(*) filter (where status = 'fail' and severity = 'error') as errors,
                            count(*) filter (where status = 'fail' and severity = 'warn') as warnings
                     from ops.dq_results group by run_id order by 2""")
    alerts = _q("select created_at, run_id, component, severity, message from ops.alerts order by created_at desc limit 50")
    slow_models = _q("""select task_name, round(avg(duration_s), 3) as avg_seconds, count(*) as runs
                        from ops.task_runs where source = 'dbt' and task_name like 'dbt:%'
                        group by 1 order by 2 desc limit 10""")

    finished = [r for r in runs if r["status"] != "running"]
    headline = {
        "pipeline_runs": len(finished),
        "success_rate_pct": round(100 * sum(r["status"] == "success" for r in finished) / len(finished), 1) if finished else None,
        "failed_runs": sum(r["status"] == "failed" for r in finished),
        "records_loaded_total": int(sum(r["loaded"] or 0 for r in ingestion)),
        "records_rejected_total": int(sum(r["rejected"] or 0 for r in ingestion)),
        "open_alerts": len(alerts),
        "sources_down": [h["source"] for h in health if not h["available"]],
    }
    report = {"generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "headline": headline,
              "runs": runs, "ingestion_runs": ingestion, "by_source": by_source, "failures": failures,
              "source_health": health, "freshness": freshness, "dq_trend": dq_trend, "alerts": alerts,
              "slowest_dbt_models": slow_models}
    out = settings.reports_dir / "monitoring"
    out.mkdir(parents=True, exist_ok=True)
    (out / "monitoring_report.json").write_text(json.dumps(report, indent=2, default=str))
    (out / "monitoring_report.md").write_text(_markdown(report))
    log.info("monitoring report written: %s", headline)
    return report


def _table(rows: list[dict], cols: list[str]) -> list[str]:
    if not rows:
        return ["_none_", ""]
    out = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for r in rows:
        out.append("| " + " | ".join("" if r.get(c) is None else str(r.get(c)).replace("|", "/")[:120] for c in cols) + " |")
    return out + [""]


def _markdown(r: dict) -> str:
    h = r["headline"]
    lines = ["# Pipeline Monitoring Report", "", f"Generated {r['generated_at']}", "",
             f"- Pipeline runs: **{h['pipeline_runs']}**, success rate **{h['success_rate_pct']}%**, failed runs {h['failed_runs']}",
             f"- Records loaded by ingestion: **{h['records_loaded_total']:,}**, rejected at ingestion: {h['records_rejected_total']:,}",
             f"- Alerts recorded: {h['open_alerts']}; sources currently down: {h['sources_down'] or 'none'}", "",
             "## Ingestion runs", ""]
    lines += _table(r["ingestion_runs"], ["run_id", "status", "duration_s", "extracted", "loaded", "rejected", "api_calls", "records_per_minute"])
    lines += ["## By source", ""] + _table(r["by_source"], ["source", "task_runs", "failed", "loaded", "rejected", "rejected_pct", "avg_seconds_when_loading"])
    lines += ["## Source health (latest probe)", ""] + _table(r["source_health"], ["source", "available", "latency_ms", "checked_at"])
    lines += ["## Freshness", ""] + _table(r["freshness"], ["source", "newest_source_record", "last_ingested"])
    lines += ["## Ingestion failures and retries", ""] + _table(r["failures"], ["source", "stage", "failures", "last_seen", "example_error"])
    lines += ["## Data quality trend", ""] + _table(r["dq_trend"], ["run_id", "checked_at", "checks", "passed", "errors", "warnings"])
    lines += ["## Slowest dbt models (average)", ""] + _table(r["slowest_dbt_models"], ["task_name", "avg_seconds", "runs"])
    lines += ["## Recent alerts", ""] + _table(r["alerts"][:20], ["created_at", "component", "severity", "message"])
    lines += ["## All runs", ""] + _table(r["runs"], ["run_id", "pipeline", "trigger_type", "status", "duration_s", "error"])
    return "\n".join(lines)


if __name__ == "__main__":
    build_monitoring_report()
