"""Tests for app/: SQL files, the read-only SQL guard, the MCP tools, the data layer and the
Streamlit app (headless, demo data). Nothing here touches Snowflake or the network."""

from __future__ import annotations

import asyncio
import json
import re
import sys
from pathlib import Path

import pytest

pytest.importorskip("pandas")
sqlglot = pytest.importorskip("sqlglot")
from sqlglot import exp  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "app"
sys.path.insert(0, str(APP))

import db as dbmod  # noqa: E402
import demo_data  # noqa: E402
import mcp_tools  # noqa: E402
import queries  # noqa: E402
import sql_guard  # noqa: E402
from dw_schema import TABLES, TEMP_REGIMES  # noqa: E402

SQL_FILES = sorted(p.relative_to(APP / "sql").as_posix() for p in (APP / "sql").rglob("*.sql"))


@pytest.fixture(scope="module")
def demo():
    return demo_data.DemoDB()


def _parse(name: str) -> exp.Expression:
    statements = [s for s in sqlglot.parse(queries.sql_text(name), read="snowflake") if s]
    assert len(statements) == 1, f"{name}: expected one statement"
    return statements[0]


# ---------------------------------------------------------------------------- SQL files
def test_every_sql_file_is_registered_and_vice_versa():
    registered = sorted(q.file for q in queries.QUERIES.values())
    assert registered == SQL_FILES


@pytest.mark.parametrize("name", sorted(queries.QUERIES))
def test_sql_parses_as_one_query_with_a_documented_header(name):
    tree = _parse(name)
    assert isinstance(tree, exp.Select | exp.Union), name
    text = queries.sql_text(name)
    header = text.split("\n\n")[0]
    for needed in ("Grain of the result:", "Binds:", "Why it is correct:"):
        assert needed in header, f"{name}: header lacks {needed!r}"


@pytest.mark.parametrize("name", sorted(queries.QUERIES))
def test_binds_match_the_registry(name):
    assert set(queries.bind_names(queries.sql_text(name))) == set(queries.QUERIES[name].defaults)


def _from_sources(sel: exp.Select) -> list[exp.Expression]:
    frm = sel.args.get("from") or sel.args.get("from_")
    out = [frm.this] if frm is not None else []
    out += [j.this for j in sel.args.get("joins") or []]
    return out


def _local_aliases(sel: exp.Select) -> dict[str, str | None]:
    """alias -> contract table key ('DW.FACT_BA_HOUR'), or None for a CTE / subquery."""
    out: dict[str, str | None] = {}
    for src in _from_sources(sel):
        if isinstance(src, exp.Table):
            key = f"{src.db}.{src.name}".upper() if src.db else None
            out[src.alias_or_name.upper()] = key
        elif src.alias:
            out[src.alias.upper()] = None
    return out


@pytest.mark.parametrize("name", sorted(queries.QUERIES))
def test_sql_only_uses_contract_tables_and_columns(name):
    tree = _parse(name)
    ctes = {c.alias_or_name.upper() for c in tree.find_all(exp.CTE)}
    for t in tree.find_all(exp.Table):
        if t.name.upper() in ctes and not t.db:
            continue
        assert t.catalog.upper() == "GRIDWATCH", f"{name}: {t.sql()} must be GRIDWATCH.<schema>.<t>"
        key = f"{t.db}.{t.name}".upper()
        assert key in TABLES, f"{name}: {key} is not a contract table"
    checked = 0
    for col in tree.find_all(exp.Column):
        if not col.table:
            continue
        sel = col.find_ancestor(exp.Select)
        while sel is not None:
            aliases = _local_aliases(sel)
            if col.table.upper() in aliases:
                key = aliases[col.table.upper()]
                if key is not None and not isinstance(col.this, exp.Star):
                    assert col.name.upper() in TABLES[key], f"{name}: {key} has no {col.name}"
                    checked += 1
                break
            sel = sel.find_ancestor(exp.Select)
        else:
            pytest.fail(f"{name}: alias {col.table!r} of {col.sql()} is not in scope")
    assert checked > 0, f"{name}: no qualified base-table column was checked"


def test_dw_schema_matches_the_snowflake_ddl():
    files = [ROOT / "models" / "snowflake" / f for f in ("02_dims.sql", "03_facts.sql")]
    if not all(f.exists() for f in files):
        pytest.skip("models/snowflake DDL not present")
    ddl = "\n".join(f.read_text(encoding="utf-8") for f in files)
    found: dict[str, set[str]] = {}
    pat = r"CREATE TABLE IF NOT EXISTS GRIDWATCH\.(\w+)\.(\w+) \((.*?)\n\)"
    for schema, table, body in re.findall(pat, ddl, re.S):
        cols = {
            line.split()[0].upper()
            for line in body.splitlines()
            if line.strip() and not line.strip().startswith(("--", "PRIMARY", "UNIQUE"))
        }
        found[f"{schema}.{table}".upper()] = cols
    for key, cols in TABLES.items():
        assert key in found, f"{key} missing from models/snowflake DDL"
        missing = set(cols) - found[key]
        assert not missing, f"{key}: app expects {sorted(missing)}, DDL does not have them"


def test_temp_regimes_match_lake_contracts():
    contracts = pytest.importorskip("lake.contracts")
    assert tuple(TEMP_REGIMES) == tuple(contracts.TEMP_REGIMES)


# ---------------------------------------------------------------------------- bind plumbing
def test_bind_tokenizer_skips_strings_comments_and_casts():
    sql = "SELECT ':no' AS a, x::INT, %s -- :nope\n/* :nah */ FROM t WHERE c = :yes AND d = :yes"
    sql = sql % "'%'"
    assert queries.bind_names(sql) == ["yes"]
    py = queries.to_pyformat(sql)
    assert "%(yes)s" in py and "':no'" in py and "x::INT" in py and "'%%'" in py


def test_render_literals_escapes_values():
    sql = "SELECT * FROM t WHERE a = :a AND b = :b AND c = :c AND d IS NULL OR :d"
    out = queries.render_literals(sql, {"a": "O'Brien\\", "b": 3, "c": 1.5, "d": None})
    assert "a = 'O''Brien\\\\'" in out and "b = 3" in out and "c = 1.5" in out
    assert out.endswith("OR NULL")
    with pytest.raises(ValueError):
        queries.literal(float("nan"))
    with pytest.raises(KeyError):
        queries.render_literals("SELECT :missing", {})


def test_params_for_rejects_unknown_names():
    with pytest.raises(KeyError):
        queries.params_for("q1_ba_ranking", {"sesaon": "summer"})
    assert queries.params_for("q4_live", {"hours": 24})["hours"] == 24


class _FakeCursor:
    def __init__(self, log):
        self.log, self.description = log, [("A",), ("B",)]

    def execute(self, sql, binds=None):
        self.log.append((sql, binds))

    def fetchall(self):
        import decimal

        return [(1, decimal.Decimal("0.25"))]

    def close(self):
        pass


class _FakeConn:
    def __init__(self):
        self.log = []

    def cursor(self):
        return _FakeCursor(self.log)

    def is_closed(self):
        return False


def test_connector_backend_sends_pyformat_binds_and_converts_decimals():
    conn = _FakeConn()
    cdb = dbmod.ConnectorDB(lambda: conn)
    df = cdb.query("q1_ba_ranking", season="summer")
    sql, binds = conn.log[-1]
    assert "%(season)s" in sql and ":season" not in sql.split("WITH", 1)[1]
    assert binds["season"] == "summer" and binds["min_hours"] == 500
    assert df["B"].dtype == float
    cdb.query("overview_by_year")  # no binds: plain execute, no %% escaping
    assert conn.log[-1][1] is None


def test_snowpark_backend_inlines_literals():
    seen = []

    class _Session:
        def sql(self, text):
            seen.append(text)

            class _R:
                def to_pandas(self):
                    import pandas as pd

                    return pd.DataFrame({"x": [1]})

            return _R()

    sdb = dbmod.SnowparkDB(_Session())
    out = sdb.query("q4_live", hours=24, entity_type="ba")
    assert "1 - 24" in seen[-1] and "'ba' IS NULL" in seen[-1]
    assert list(out.columns) == ["X"]


# ---------------------------------------------------------------------------- read-only guard
@pytest.mark.parametrize(
    "sql",
    [
        "DROP TABLE DW.FACT_BA_HOUR",
        "DELETE FROM FACT_BA_HOUR",
        "INSERT INTO t SELECT 1",
        "UPDATE t SET a = 1",
        "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE",
        "CREATE OR REPLACE TABLE t AS SELECT 1",
        "ALTER SESSION SET QUERY_TAG = 'x'",
        "USE ROLE ACCOUNTADMIN",
        "CALL OPS.LOAD_ALL()",
        "SHOW TABLES",
        "GRANT ROLE GRIDWATCH_LOADER TO USER x",
        "PUT file:///etc/passwd @%t",
        "SELECT 1; DROP TABLE t",
        "SELECT 1 -- comment\n; DELETE FROM t",
        "SELECT 1 /* x */ ; /* y */ SELECT 2",
        "SELECT * INTO new_t FROM FACT_BA_HOUR",
        "SELECT SYSTEM$CANCEL_ALL_QUERIES(1)",
        "SELECT * FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY",
        "SELECT * FROM GRIDWATCH.STAGE.BA_HOUR",
        "EXPLAIN SELECT 1",
        "",
        "   ",
    ],
)
def test_guard_rejects(sql):
    with pytest.raises(sql_guard.UnsafeSQL):
        sql_guard.guard(sql)


def test_guard_enforces_limit_and_strips_comments():
    safe, n = sql_guard.guard("SELECT BA_CODE FROM DW.DIM_BA /* DROP TABLE x */ -- hi")
    assert n == 200 and safe.endswith("LIMIT 200") and "DROP" not in safe and "--" not in safe
    safe, n = sql_guard.guard("SELECT 1 FROM t LIMIT 100000", limit=50)
    assert n == 50 and safe.endswith("LIMIT 50")
    safe, n = sql_guard.guard("SELECT 1 FROM t LIMIT 5")
    assert n == 5 and safe.endswith("LIMIT 5")
    _, n = sql_guard.guard("SELECT 1", limit=10**9)
    assert n == sql_guard.MAX_LIMIT
    safe, _ = sql_guard.guard("SELECT 1 UNION ALL SELECT 2")
    assert safe.endswith("LIMIT 200")


def test_guard_accepts_reads_with_keywords_in_strings_and_ctes():
    sql = (
        "WITH x AS (SELECT BA_CODE FROM GRIDWATCH.DW.FACT_BA_HOUR WHERE SOURCE = 'drop; delete') "
        "SELECT BA_CODE, GET(ARRAY_CONSTRUCT(1), 0) AS G FROM x;"
    )
    safe, _ = sql_guard.guard(sql)
    assert "'drop; delete'" in safe and ";" not in safe.replace("'drop; delete'", "")


# ---------------------------------------------------------------------------- demo data
def test_demo_tables_have_contract_columns(demo):
    for key, df in demo.tables.items():
        assert list(df.columns) == list(TABLES[key]), key


@pytest.mark.parametrize("name", sorted(queries.QUERIES))
def test_demo_query_returns_the_sql_output_columns(demo, name):
    df = demo.query(name)
    assert list(df.columns) == demo_data.output_columns(queries.sql_text(name))
    assert len(df) > 0, f"{name}: demo returned no rows"


def test_demo_numbers_are_shaped_like_week8(demo):
    zones = demo.query("q1_ny_zones")
    assert zones["RATIO_TO_SYSTEM"].max() > 1.5  # zones miss more than the system
    ranked = set(demo.query("q1_ba_ranking")["BA_CODE"])
    assert "PSEI" not in ranked  # dq_suspect BA is excluded
    bins = demo.query("q2_temp_bins")
    assert bins["MEAN_APE"].iloc[-1] > bins["MEAN_APE"].iloc[0]
    ex = demo.query("check_example_hour").iloc[0]
    assert ex["ERROR_OK"] and ex["APE_OK"] and ex["REGIME_OK"] and ex["LOCAL_HOUR_OK"]


# ---------------------------------------------------------------------------- MCP tools
class _RecordingDB:
    """Fake backend: registered queries from the demo, ad-hoc SQL recorded."""

    mode = "fake"

    def __init__(self, demo):
        self.demo, self.sql_seen = demo, []

    def query(self, name, **params):
        return self.demo.query(name, **params)

    def sql(self, text):
        import pandas as pd

        self.sql_seen.append(text)
        return pd.DataFrame({"N": range(500)})


def test_mcp_list_and_profile(demo):
    fake = _RecordingDB(demo)
    out = mcp_tools.list_balancing_authorities(db=fake)
    assert out["row_count"] == 8 and "?" not in {r["BA_CODE"] for r in out["rows"]}
    prof = mcp_tools.ba_profile("nyis", db=fake)
    assert prof["args"]["ba_code"] == "NYIS" and prof["rows"][0]["SEASON"] == "all"
    assert prof["ba"]["BA_NAME"].startswith("New York")
    with pytest.raises(mcp_tools.ToolInputError):
        mcp_tools.ba_profile("ZZZZ", db=fake)
    with pytest.raises(mcp_tools.ToolInputError):
        mcp_tools.ba_profile("NYIS'; DROP TABLE x", db=fake)


def test_mcp_top_misses_validates_and_limits(demo):
    fake = _RecordingDB(demo)
    out = mcp_tools.top_misses(season="Summer", regime="65-80F", limit=3, db=fake)
    assert out["args"]["season"] == "summer" and out["args"]["regime_key"] == 5
    assert out["row_count"] == 3 and out["truncated"]
    assert mcp_tools.top_misses(regime=7, local_hour="17", db=fake)["args"]["local_hour"] == 17
    for bad in (
        {"season": "monsoon"},
        {"local_hour": 24},
        {"regime": "hot"},
        {"limit": 0},
        {"start_date": "2024-13-01"},
    ):
        with pytest.raises(mcp_tools.ToolInputError):
            mcp_tools.top_misses(**bad, db=fake)


def test_mcp_live_alerts_and_explain(demo):
    out = mcp_tools.live_alerts(hours=48, db=_RecordingDB(demo))
    assert out["row_count"] > 0 and out["by_entity"]
    # small enough for a Claude client: few rows, alerts first, the summary counts every hour
    assert out["row_count"] <= mcp_tools.LIVE_ALERT_ROWS
    tiers = [r["SEVERITY"] != "alert" for r in out["rows"]]
    assert tiers == sorted(tiers)
    counted = sum(e["N_ALERTS"] + e["N_ELEVATED"] for e in out["by_entity"])
    assert counted == out["n_flagged_hours"] >= out["row_count"]
    assert len(json.dumps(out, default=str)) < 2 * mcp_tools.MAX_RESULT_CHARS
    assert mcp_tools.explain_metric("MAPE")["metric"] == "abs_pct_error"
    assert "forecast_mw - demand_mw" in mcp_tools.explain_metric("error_mw")["definition"]
    assert mcp_tools.explain_metric("nonsense")["found"] is False


def test_mcp_run_readonly_sql_guards_and_truncates(demo):
    fake = _RecordingDB(demo)
    out = mcp_tools.run_readonly_sql("SELECT 1 AS N FROM DW.FACT_BA_HOUR", limit=20, db=fake)
    assert fake.sql_seen[-1].endswith("LIMIT 20") and out["row_count"] == 20 and out["truncated"]
    with pytest.raises(mcp_tools.ToolInputError):
        mcp_tools.run_readonly_sql("SELECT 1; DROP TABLE t", db=fake)
    assert len(fake.sql_seen) == 1  # the rejected statement never reached the backend


def test_mcp_run_readonly_sql_on_demo_sqlite(demo):
    out = mcp_tools.run_readonly_sql(
        "SELECT BA_CODE, COUNT(*) AS N FROM GRIDWATCH.DW.FACT_BA_HOUR GROUP BY BA_CODE", db=demo
    )
    assert out["row_count"] == 8


def test_mcp_server_registers_six_read_only_tools(monkeypatch):
    pytest.importorskip("mcp")
    import mcp_server

    tools = asyncio.run(mcp_server.mcp.list_tools())
    names = {t.name for t in tools}
    assert names == {
        "list_balancing_authorities",
        "top_misses",
        "ba_profile",
        "live_alerts",
        "explain_metric",
        "run_readonly_sql",
    }
    for t in tools:  # mcp 2.x exposes snake_case fields, 1.x camelCase
        hint = getattr(t.annotations, "read_only_hint", None)
        assert hint or getattr(t.annotations, "readOnlyHint", None), t.name


# ---------------------------------------------------------------------------- Streamlit app
def test_streamlit_app_runs_every_page_in_demo_mode(monkeypatch, demo):
    pytest.importorskip("streamlit")
    from streamlit.testing.v1 import AppTest

    monkeypatch.setenv("GRIDWATCH_DEMO", "1")
    dbmod.set_db(demo)
    try:
        at = AppTest.from_file(str(APP / "streamlit_app.py"), default_timeout=120).run()
        assert not at.exception
        for page in (
            "Overview",
            "Pipeline status",
            "Q1 Where & when",
            "Q2 Why",
            "Q3 Cost",
            "Q4 Live panel",
            "Data checks",
            "About",
        ):
            at.sidebar.radio(key="page").set_value(page).run()
            assert not at.exception, (page, [e.value for e in at.exception])
            assert not at.error, (page, [e.value for e in at.error])
        at.sidebar.radio(key="page").set_value("Q1 Where & when").run()
        at.selectbox(key="q1_season").set_value("summer").run()
        at.selectbox(key="q1_regime").set_value("6: 80-90F").run()
        assert not at.exception and not at.error
    finally:
        dbmod.set_db(None)


def test_alert_tier_is_one_number_across_app_and_views():
    # views take no binds, so 06_views.sql repeats queries.ALERT_RATIO
    views = (ROOT / "models" / "snowflake" / "06_views.sql").read_text(encoding="ascii")
    assert views.count(f"a.RATIO >= {queries.ALERT_RATIO} THEN 'alert'") == 2
    for name in ("q4_live", "q4_alerts", "overview_kpis"):
        assert queries.QUERIES[name].defaults["alert_ratio"] == queries.ALERT_RATIO
        assert ":alert_ratio" in queries.sql_text(name)


def test_demo_key_checks_have_the_same_names_as_the_sql(demo):
    """The demo backend hand-builds the key checks; their names must match the SQL's, in order."""
    sql = queries.sql_text("check_key_uniqueness")
    names = re.findall(r"^SELECT '([^']+)'", sql, flags=re.M)
    assert len(names) == 11
    got = demo.query("check_key_uniqueness")
    assert got["CHECK_NAME"].tolist() == names
    assert (got["VALUE"] == got["EXPECTED"]).all()
