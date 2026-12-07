"""Run bookkeeping for the ingestion layer: runs, task runs, watermarks, processed files,
failures, quarantine and alerts. Everything is written to the ops schema so the
monitoring report and dashboard can be built from SQL."""
from __future__ import annotations

import hashlib
import json
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import requests

from common.config import settings
from common.db import connect
from common.logging_utils import get_logger, kv

log = get_logger("ingestion")


def new_run_id(pipeline: str) -> str:
    return f"{pipeline}__{datetime.now(timezone.utc):%Y%m%dT%H%M%S}__{uuid.uuid4().hex[:6]}"


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


# ----------------------------------------------------------------------------- runs
def start_run(pipeline: str, trigger_type: str = "manual", run_id: str | None = None) -> str:
    run_id = run_id or new_run_id(pipeline)
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""INSERT INTO ops.pipeline_runs (run_id, pipeline, trigger_type, status)
                       VALUES (%s, %s, %s, 'running')
                       ON CONFLICT (run_id) DO UPDATE SET status='running', started_at=now(), finished_at=NULL, error=NULL""",
                    (run_id, pipeline, trigger_type))
    return run_id


def finish_run(run_id: str, status: str, error: str | None = None) -> None:
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""UPDATE ops.pipeline_runs SET status=%s, error=%s, finished_at=now(),
                              duration_s=EXTRACT(EPOCH FROM now()-started_at) WHERE run_id=%s""",
                    (status, error, run_id))


@dataclass
class TaskStats:
    records_extracted: int = 0
    records_loaded: int = 0
    records_inserted: int = 0
    records_updated: int = 0
    records_rejected: int = 0
    api_calls: int = 0
    extra: dict = field(default_factory=dict)


@contextmanager
def task_run(run_id: str, task_name: str, source: str | None = None):
    """Record a task in ops.task_runs. Yields a TaskStats the task fills in."""
    with connect() as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO ops.task_runs (run_id, task_name, source, status) VALUES (%s,%s,%s,'running') RETURNING task_run_id",
                    (run_id, task_name, source))
        tid = cur.fetchone()[0]
    stats, t0 = TaskStats(), time.perf_counter()
    try:
        yield stats
    except Exception as e:
        _close_task(tid, "failed", stats, time.perf_counter() - t0, f"{type(e).__name__}: {e}"[:2000])
        log.error("task failed %s", kv(task=task_name, error=e))
        raise
    _close_task(tid, "success", stats, time.perf_counter() - t0, None)
    log.info("task done %s", kv(task=task_name, extracted=stats.records_extracted, loaded=stats.records_loaded,
                                 rejected=stats.records_rejected, api_calls=stats.api_calls,
                                 seconds=round(time.perf_counter() - t0, 2)))


def _close_task(tid, status, s: TaskStats, dur, err):
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""UPDATE ops.task_runs SET status=%s, finished_at=now(), duration_s=%s, records_extracted=%s,
                              records_loaded=%s, records_inserted=%s, records_updated=%s, records_rejected=%s,
                              api_calls=%s, error_message=%s WHERE task_run_id=%s""",
                    (status, round(dur, 3), s.records_extracted, s.records_loaded, s.records_inserted,
                     s.records_updated, s.records_rejected, s.api_calls, err, tid))


# ----------------------------------------------------------------------------- watermarks and files
def get_watermark(source: str, default: str = "1970-01-01T00:00:00+00:00") -> str:
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT watermark_value FROM ops.watermarks WHERE source=%s", (source,))
        row = cur.fetchone()
    return row[0] if row else default


def set_watermark(cur, source: str, value: str, run_id: str) -> None:
    """Called with the cursor of the load transaction so data and watermark commit together."""
    cur.execute("""INSERT INTO ops.watermarks (source, watermark_value, run_id) VALUES (%s,%s,%s)
                   ON CONFLICT (source) DO UPDATE SET watermark_value=EXCLUDED.watermark_value,
                   updated_at=now(), run_id=EXCLUDED.run_id""", (source, value, run_id))


def processed_hashes(source: str) -> set[tuple[str, str]]:
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT file_name, file_hash FROM ops.processed_files WHERE source=%s", (source,))
        return {(a, b) for a, b in cur.fetchall()}


def mark_processed(cur, source: str, file_name: str, file_hash: str, rows: int, run_id: str) -> None:
    cur.execute("""INSERT INTO ops.processed_files (source, file_name, file_hash, row_count, run_id)
                   VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""", (source, file_name, file_hash, rows, run_id))


# ----------------------------------------------------------------------------- failures, quarantine, alerts
def log_failure(run_id: str, source: str, stage: str, error: str, attempt: int | None = None, context: dict | None = None) -> None:
    with connect() as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO ops.ingestion_failures (run_id, source, stage, attempt, error, context) VALUES (%s,%s,%s,%s,%s,%s)",
                    (run_id, source, stage, attempt, error[:2000], json.dumps(context or {}, default=str)))


def quarantine(cur, run_id: str, source: str, rows: list[tuple[str | None, str, dict]]) -> None:
    """rows: (record_key, reason, payload)."""
    if rows:
        cur.executemany("INSERT INTO ops.quarantine (run_id, source, record_key, reason, payload) VALUES (%s,%s,%s,%s,%s)",
                        [(run_id, source, k, reason, json.dumps(p, default=str)) for k, reason, p in rows])


def raise_alert(run_id: str | None, component: str, severity: str, message: str) -> None:
    """Store the alert, log it, and post it to ALERT_WEBHOOK_URL (Slack/Teams style) when configured."""
    with connect() as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO ops.alerts (run_id, component, severity, message) VALUES (%s,%s,%s,%s)",
                    (run_id, component, severity, message[:2000]))
    log.warning("ALERT %s", kv(component=component, severity=severity, message=message))
    if settings.alert_webhook_url:
        try:
            requests.post(settings.alert_webhook_url, json={"text": f"[{severity}] {component}: {message}"}, timeout=5)
        except requests.RequestException as e:   # alerting must never break the pipeline
            log.error("alert webhook failed: %s", e)
