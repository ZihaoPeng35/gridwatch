"""The one place the app and the MCP server touch data.

`get_db()` picks a backend:
1. GRIDWATCH_DEMO=1          -> DemoDB: synthetic tables from demo_data.py, no network at all.
2. Streamlit in Snowflake    -> SnowparkDB on get_active_session() (the app owner's session).
3. otherwise (local, MCP)    -> ConnectorDB: snowflake-connector-python, key-pair auth from env
                                (SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PRIVATE_KEY_PATH,
                                optional SNOWFLAKE_PRIVATE_KEY_PASSPHRASE, SNOWFLAKE_ROLE default
                                GRIDWATCH_RO, SNOWFLAKE_WAREHOUSE default GRIDWATCH_WH), or a named
                                connection from ~/.snowflake/config.toml in SNOWFLAKE_CONNECTION.
Every backend has the same two methods, so tests swap in a fake:
    query(name, **params) -> DataFrame   a registered SQL file from app/sql (queries.py)
    sql(text) -> DataFrame               an ad-hoc statement (only via the MCP read-only guard)
Column names come back upper case, as Snowflake returns them.
"""

from __future__ import annotations

import decimal
import os
import threading
from typing import Any, Protocol

import pandas as pd
import queries

QUERY_TAG = "gridwatch_app"
STATEMENT_TIMEOUT_S = 120


class DB(Protocol):
    mode: str

    def query(self, name: str, **params: Any) -> pd.DataFrame: ...

    def sql(self, text: str) -> pd.DataFrame: ...


def demo_enabled() -> bool:
    return os.environ.get("GRIDWATCH_DEMO", "").strip().lower() in ("1", "true", "yes")


def normalize(df: pd.DataFrame) -> pd.DataFrame:
    """Upper-case names; Snowflake NUMBER(p,s) arrives as Decimal objects -> float (Altair and
    JSON cannot serialize Decimal)."""
    df.columns = [str(c).upper() for c in df.columns]
    for c in df.columns:
        if df[c].dtype == object:
            first = df[c].dropna()
            if len(first) and isinstance(first.iloc[0], decimal.Decimal):
                df[c] = df[c].astype(float)
    return df


class SnowparkDB:
    """Streamlit in Snowflake. Binds are inlined as literals from validated values."""

    mode = "snowflake (Streamlit in Snowflake)"

    def __init__(self, session: Any):
        self._session = session

    def query(self, name: str, **params: Any) -> pd.DataFrame:
        p = queries.params_for(name, params)
        return self.sql(queries.render_literals(queries.sql_text(name), p))

    def sql(self, text: str) -> pd.DataFrame:
        return normalize(self._session.sql(text).to_pandas())


class ConnectorDB:
    """snowflake-connector-python; pyformat binds are escaped by the connector (client side)."""

    mode = "snowflake (connector)"

    def __init__(self, conn_factory=None):
        self._factory = conn_factory or connect_from_env
        self._conn = None
        self._lock = threading.Lock()

    def _connection(self):
        with self._lock:
            if self._conn is None or self._conn.is_closed():
                self._conn = self._factory()
            return self._conn

    def _execute(self, text: str, binds: dict[str, Any] | None) -> pd.DataFrame:
        cur = self._connection().cursor()
        try:
            cur.execute(text, binds) if binds else cur.execute(text)
            cols = [c[0] for c in cur.description]
            return normalize(pd.DataFrame.from_records(cur.fetchall(), columns=cols))
        finally:
            cur.close()

    def query(self, name: str, **params: Any) -> pd.DataFrame:
        text = queries.sql_text(name)
        if not queries.bind_names(text):
            return self._execute(text, None)
        return self._execute(queries.to_pyformat(text), queries.params_for(name, params))

    def sql(self, text: str) -> pd.DataFrame:
        return self._execute(text, None)


def connect_from_env():
    """Open a connector session. Secrets come from env / config.toml, never from code."""
    import snowflake.connector

    session_parameters = {
        "QUERY_TAG": QUERY_TAG,
        "STATEMENT_TIMEOUT_IN_SECONDS": STATEMENT_TIMEOUT_S,
    }
    common = {
        "database": "GRIDWATCH",
        "schema": "DW",
        "session_parameters": session_parameters,
    }
    name = os.environ.get("SNOWFLAKE_CONNECTION")
    if name:
        return snowflake.connector.connect(connection_name=name, **common)
    missing = [k for k in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER") if not os.environ.get(k)]
    key_path = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH")
    if missing or not key_path:
        raise RuntimeError(
            "Snowflake is not configured: set SNOWFLAKE_CONNECTION, or SNOWFLAKE_ACCOUNT, "
            "SNOWFLAKE_USER and SNOWFLAKE_PRIVATE_KEY_PATH (or GRIDWATCH_DEMO=1 for demo data)."
        )
    kwargs: dict[str, Any] = {
        "account": os.environ["SNOWFLAKE_ACCOUNT"],
        "user": os.environ["SNOWFLAKE_USER"],
        "role": os.environ.get("SNOWFLAKE_ROLE", "GRIDWATCH_RO"),
        "warehouse": os.environ.get("SNOWFLAKE_WAREHOUSE", "GRIDWATCH_WH"),
        "authenticator": "SNOWFLAKE_JWT",
        "private_key_file": key_path,
        **common,
    }
    passphrase = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE")
    if passphrase:
        kwargs["private_key_file_pwd"] = passphrase
    return snowflake.connector.connect(**kwargs)


_db: DB | None = None
_db_lock = threading.Lock()


def get_db() -> DB:
    global _db
    with _db_lock:
        if _db is None:
            _db = _make_db()
        return _db


def set_db(db: DB | None) -> None:
    """Tests inject a fake (or reset with None)."""
    global _db
    with _db_lock:
        _db = db


def _make_db() -> DB:
    if demo_enabled():
        from demo_data import DemoDB

        return DemoDB()
    try:
        from snowflake.snowpark.context import get_active_session

        return SnowparkDB(get_active_session())
    except Exception:  # not in Snowflake (no snowpark, or no active session)
        return ConnectorDB()
