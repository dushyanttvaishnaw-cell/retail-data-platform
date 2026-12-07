"""Run dbt from Python/Airflow and record each model's timing in ops.task_runs."""
from __future__ import annotations

import json
import re
import os
import subprocess
import time

from common.config import settings
from common.db import connect
from common.logging_utils import get_logger
from ingestion import run_context as rc

log = get_logger("dbt")


def run_dbt(args: list[str], run_id: str | None = None) -> dict:
    """Run `dbt <args>`, store per-node results, raise if dbt fails. Returns a summary dict."""
    env = {**os.environ, "DBT_PROFILES_DIR": str(settings.dbt_dir)}
    cmd = [settings.dbt_bin, *args, "--project-dir", str(settings.dbt_dir)]
    log.info("running %s", " ".join(cmd))
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, cwd=settings.dbt_dir, env=env, capture_output=True, text=True)
    elapsed = time.perf_counter() - t0
    tail = re.sub(r"\x1b\[[0-9;]*m", "", "\n".join(proc.stdout.splitlines()[-25:]))   # strip terminal colours
    log.info("dbt finished in %.2fs (exit %s)\n%s", elapsed, proc.returncode, tail)
    summary = {"command": " ".join(args), "exit_code": proc.returncode, "seconds": round(elapsed, 2), "nodes": []}
    results_file = settings.dbt_dir / "target" / "run_results.json"
    if results_file.exists():
        res = json.loads(results_file.read_text())
        for r in res.get("results", []):
            node = r["unique_id"]
            summary["nodes"].append({"node": node, "status": r["status"], "seconds": round(r.get("execution_time") or 0, 3),
                                     "rows": (r.get("adapter_response") or {}).get("rows_affected")})
        if run_id:
            with connect() as conn, conn.cursor() as cur:
                cur.executemany(
                    """INSERT INTO ops.task_runs (run_id, task_name, source, status, finished_at, duration_s, records_loaded, error_message)
                       VALUES (%s, %s, 'dbt', %s, now(), %s, %s, %s)""",
                    [(run_id, n["node"].replace("model.retail_dw.", "dbt:").replace("test.retail_dw.", "test:")[:200],
                      "success" if n["status"] in ("success", "pass", "warn") else ("skipped" if n["status"] == "skipped" else "failed"),
                      n["seconds"], n["rows"] or 0, None if n["status"] in ("success", "pass", "warn", "skipped") else n["status"])
                     for n in summary["nodes"]])
    if proc.returncode != 0:
        if run_id:
            rc.raise_alert(run_id, "dbt", "error", f"dbt {' '.join(args)} failed (exit {proc.returncode})")
        raise RuntimeError(f"dbt {' '.join(args)} failed:\n{tail}\n{proc.stderr[-2000:]}")
    return summary
