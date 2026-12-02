"""Connection and schema management for the canonical PostgreSQL database.

The database lives on the same PostgreSQL server as the Airflow metadata database
(service ``postgres`` in docker-compose.yml) under its own name, ``tcmon``:

    TCMON_DB_URL=postgresql://airflow:airflow@postgres:5432/tcmon

``ensure_database()`` creates it the first time and applies sql/002_canonical_schema.sql,
whose statements are all idempotent.
"""
from __future__ import annotations

import logging
import os
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

log = logging.getLogger(__name__)

DEFAULT_URL = "postgresql://airflow:airflow@postgres:5432/tcmon"
SCHEMA_FILE = Path(__file__).resolve().parents[3] / "sql" / "002_canonical_schema.sql"


def db_url() -> str:
    return os.getenv("TCMON_DB_URL", DEFAULT_URL)


def available() -> bool:
    """True when the database answers (used by the dashboards to fall back to Parquet)."""
    try:
        with connect() as conn, conn.cursor() as cur:
            cur.execute("SELECT 1")
        return True
    except Exception as exc:                       # driver missing, server down, wrong URL
        log.info("Database not available (%s): %s", db_url().split("@")[-1], exc)
        return False


@contextmanager
def connect(url: str | None = None):
    import psycopg2
    conn = psycopg2.connect(url or db_url(), connect_timeout=5)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def ensure_database(url: str | None = None) -> None:
    """Create the database if needed, then apply the schema."""
    import psycopg2
    url = url or db_url()
    parts = urlsplit(url)
    name = parts.path.lstrip("/") or "tcmon"
    maintenance = urlunsplit(parts._replace(path="/postgres"))
    try:
        psycopg2.connect(url, connect_timeout=5).close()
    except psycopg2.OperationalError as exc:
        if "does not exist" not in str(exc):
            raise
        conn = psycopg2.connect(maintenance, connect_timeout=5)
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(f'CREATE DATABASE "{name}"')
        conn.close()
        log.info("Database %s created", name)
    apply_schema(url)


def apply_schema(url: str | None = None) -> None:
    sql = SCHEMA_FILE.read_text(encoding="utf-8")
    with connect(url) as conn, conn.cursor() as cur:
        cur.execute(sql)
    log.info("Schema applied (%s)", SCHEMA_FILE.name)


def query_df(sql: str, params=None):
    """Run a SELECT and return a pandas DataFrame (column names from the cursor)."""
    import pandas as pd
    with connect() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description] if cur.description else []
        return pd.DataFrame(cur.fetchall(), columns=cols)
