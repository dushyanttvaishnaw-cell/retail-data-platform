"""Create (or verify) the warehouse schemas and tables, and the simulated CRM source tables.

    python -m scripts.init_warehouse

Safe to run repeatedly: every statement uses IF NOT EXISTS.
"""
from common.config import ROOT, settings
from common.db import connect
from common.logging_utils import get_logger

log = get_logger("init_warehouse")
DDL = ROOT / "warehouse" / "ddl"

CRM_DDL = """
CREATE SCHEMA IF NOT EXISTS crm;
CREATE TABLE IF NOT EXISTS crm.customers (
    customer_id TEXT PRIMARY KEY,
    first_name  TEXT,
    last_name   TEXT,
    email       TEXT,
    phone       TEXT,
    city        TEXT,
    state       TEXT,
    region      TEXT,
    segment     TEXT,
    created_at  TIMESTAMP NOT NULL,
    updated_at  TIMESTAMP NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_crm_customers_updated ON crm.customers (updated_at);
"""


def main() -> None:
    with connect() as conn, conn.cursor() as cur:
        for name in ("01_schemas.sql", "02_raw_tables.sql", "03_ops_tables.sql"):
            cur.execute((DDL / name).read_text())
            log.info("applied %s", name)
    with connect(settings.crm_db) as conn, conn.cursor() as cur:
        cur.execute(CRM_DDL)
        log.info("CRM source tables ready in database %s", settings.crm_db)


if __name__ == "__main__":
    main()
