-- OPS LAYER: control tables for incremental loading, monitoring, data quality and quarantine.

CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id       TEXT PRIMARY KEY,
    pipeline     TEXT NOT NULL,
    trigger_type TEXT NOT NULL DEFAULT 'manual',
    status       TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ,
    duration_s   NUMERIC(12, 3),
    error        TEXT
);

CREATE TABLE IF NOT EXISTS ops.task_runs (
    task_run_id       BIGSERIAL PRIMARY KEY,
    run_id            TEXT NOT NULL,
    task_name         TEXT NOT NULL,
    source            TEXT,
    status            TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed', 'skipped')),
    started_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at       TIMESTAMPTZ,
    duration_s        NUMERIC(12, 3),
    records_extracted INT DEFAULT 0,
    records_loaded    INT DEFAULT 0,
    records_inserted  INT DEFAULT 0,
    records_updated   INT DEFAULT 0,
    records_rejected  INT DEFAULT 0,
    api_calls         INT DEFAULT 0,
    error_message     TEXT
);
CREATE INDEX IF NOT EXISTS ix_task_runs_run ON ops.task_runs (run_id);

-- High-water marks for incremental extraction (one row per source).
CREATE TABLE IF NOT EXISTS ops.watermarks (
    source          TEXT PRIMARY KEY,
    watermark_value TEXT NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    run_id          TEXT
);

-- File-based sources: a file is loaded once; a changed file (new hash) is loaded again.
CREATE TABLE IF NOT EXISTS ops.processed_files (
    source       TEXT NOT NULL,
    file_name    TEXT NOT NULL,
    file_hash    TEXT NOT NULL,
    row_count    INT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    run_id       TEXT,
    PRIMARY KEY (source, file_name, file_hash)
);

-- Every failed ingestion attempt (including ones that later succeeded on retry).
CREATE TABLE IF NOT EXISTS ops.ingestion_failures (
    failure_id  BIGSERIAL PRIMARY KEY,
    run_id      TEXT,
    source      TEXT NOT NULL,
    stage       TEXT NOT NULL,
    attempt     INT,
    error       TEXT NOT NULL,
    context     JSONB,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Records rejected at ingestion (unreadable or missing required keys). Never silently dropped.
CREATE TABLE IF NOT EXISTS ops.quarantine (
    quarantine_id  BIGSERIAL PRIMARY KEY,
    run_id         TEXT,
    source         TEXT NOT NULL,
    record_key     TEXT,
    reason         TEXT NOT NULL,
    payload        JSONB,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.dq_results (
    dq_id       BIGSERIAL PRIMARY KEY,
    run_id      TEXT,
    check_name  TEXT NOT NULL,
    layer       TEXT NOT NULL,
    severity    TEXT NOT NULL CHECK (severity IN ('error', 'warn')),
    status      TEXT NOT NULL CHECK (status IN ('pass', 'fail')),
    failed_rows BIGINT NOT NULL DEFAULT 0,
    details     TEXT,
    checked_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.source_health (
    health_id   BIGSERIAL PRIMARY KEY,
    run_id      TEXT,
    source      TEXT NOT NULL,
    available   BOOLEAN NOT NULL,
    latency_ms  NUMERIC(10, 1),
    detail      TEXT,
    checked_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.alerts (
    alert_id   BIGSERIAL PRIMARY KEY,
    run_id     TEXT,
    component  TEXT NOT NULL,
    severity   TEXT NOT NULL,
    message    TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
