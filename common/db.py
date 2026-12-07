"""Small PostgreSQL helpers built on psycopg2."""
import contextlib
import io
from typing import Iterable, Sequence

import psycopg2
import psycopg2.extras

from common.config import settings


@contextlib.contextmanager
def connect(db: str | None = None, autocommit: bool = False):
    conn = psycopg2.connect(settings.dsn(db))
    conn.autocommit = autocommit
    try:
        yield conn
        if not autocommit:
            conn.commit()
    except Exception:
        if not autocommit:
            conn.rollback()
        raise
    finally:
        conn.close()


def execute(sql: str, params: Sequence | dict | None = None, db: str | None = None) -> None:
    with connect(db) as conn, conn.cursor() as cur:
        cur.execute(sql, params)


def fetch_all(sql: str, params: Sequence | dict | None = None, db: str | None = None) -> list[dict]:
    with connect(db) as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, params)
        return [dict(r) for r in cur.fetchall()]


def fetch_value(sql: str, params: Sequence | dict | None = None, db: str | None = None):
    with connect(db) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        row = cur.fetchone()
        return row[0] if row else None


def copy_rows(cur, table: str, columns: Sequence[str], rows: Iterable[Sequence]) -> int:
    """Bulk-load rows with COPY (much faster than row-by-row INSERT). Returns rows written."""
    buf = io.StringIO()
    n = 0
    for row in rows:
        buf.write("\t".join(_copy_escape(v) for v in row) + "\n")
        n += 1
    buf.seek(0)
    cols = ", ".join(columns)
    cur.copy_expert(f"COPY {table} ({cols}) FROM STDIN WITH (FORMAT text)", buf)
    return n


def _copy_escape(value) -> str:
    if value is None:
        return r"\N"
    s = str(value)
    return s.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r")
