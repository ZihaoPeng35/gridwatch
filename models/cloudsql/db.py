"""PostgreSQL connections for the ref schema (pg8000; optionally the Cloud SQL Python Connector).

Environment (never put credentials in code or on the command line):
    GRIDWATCH_PG_DSN        postgresql://user:password@host:port/db   (tests, local Postgres)
    GRIDWATCH_PG_INSTANCE   <project>:<region>:<instance>  -> Cloud SQL Python Connector (TLS + IAM,
                            no authorized networks needed); uses the USER/PASSWORD/DB below
    GRIDWATCH_PG_HOST, GRIDWATCH_PG_PORT (5432), GRIDWATCH_PG_DB (gridwatch),
    GRIDWATCH_PG_USER (gridwatch), GRIDWATCH_PG_PASSWORD
       e.g. through the Cloud SQL Auth Proxy on 127.0.0.1:5432
"""

from __future__ import annotations

import os
from pathlib import Path
from urllib.parse import unquote, urlparse

SQL_DIR = Path(__file__).resolve().parent
DDL_FILES = ("001_schema.sql", "002_scd2_functions.sql", "003_views.sql")


def connect(dsn: str | None = None):
    """Return a pg8000 DB-API connection with the session time zone set to UTC."""
    import pg8000.dbapi

    dsn = dsn or os.environ.get("GRIDWATCH_PG_DSN")
    instance = os.environ.get("GRIDWATCH_PG_INSTANCE")
    if dsn:
        u = urlparse(dsn)
        conn = pg8000.dbapi.connect(
            host=u.hostname or "localhost",
            port=u.port or 5432,
            database=(u.path or "/postgres").lstrip("/"),
            user=unquote(u.username or ""),
            password=unquote(u.password) if u.password else None,
        )
    elif instance:
        from google.cloud.sql.connector import Connector

        connector = Connector()
        conn = connector.connect(
            instance,
            "pg8000",
            user=os.environ.get("GRIDWATCH_PG_USER", "gridwatch"),
            password=os.environ["GRIDWATCH_PG_PASSWORD"],
            db=os.environ.get("GRIDWATCH_PG_DB", "gridwatch"),
        )
        conn._gridwatch_connector = connector  # keep it alive; closed in close()
    else:
        conn = pg8000.dbapi.connect(
            host=os.environ.get("GRIDWATCH_PG_HOST", "127.0.0.1"),
            port=int(os.environ.get("GRIDWATCH_PG_PORT", "5432")),
            database=os.environ.get("GRIDWATCH_PG_DB", "gridwatch"),
            user=os.environ.get("GRIDWATCH_PG_USER", "gridwatch"),
            password=os.environ.get("GRIDWATCH_PG_PASSWORD"),
        )
    cur = conn.cursor()
    cur.execute("SET TIME ZONE 'UTC'")
    conn.commit()
    return conn


def close(conn) -> None:
    conn.close()
    connector = getattr(conn, "_gridwatch_connector", None)
    if connector is not None:
        connector.close()


def apply_ddl(conn, files: tuple[str, ...] = DDL_FILES) -> list[str]:
    """Run the SQL files in order. Each file is one simple-protocol query, which PostgreSQL runs
    as one implicit transaction: a file applies completely or not at all. Every statement is
    idempotent (IF NOT EXISTS / OR REPLACE), so re-running is safe."""
    conn.commit()  # nothing pending: execute_simple runs outside the DB-API transaction
    done = []
    for name in files:
        conn.execute_simple((SQL_DIR / name).read_text(encoding="utf-8"))
        done.append(name)
    return done
