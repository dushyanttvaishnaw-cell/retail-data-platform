"""Drop and recreate the warehouse schemas and empty the simulated sources (fresh start).

    python -m scripts.reset_environment
"""
from common.db import connect
from common.logging_utils import get_logger
from scripts import init_warehouse
from sources import publish

log = get_logger("reset")
SCHEMAS = ["raw", "ops", "staging", "intermediate", "marts", "quarantine", "reporting", "reference", "analytics", "benchmark"]


def main() -> None:
    with connect() as conn, conn.cursor() as cur:
        for s in SCHEMAS:
            cur.execute(f"DROP SCHEMA IF EXISTS {s} CASCADE")
    log.info("dropped warehouse schemas")
    init_warehouse.main()
    publish.reset()


if __name__ == "__main__":
    main()
