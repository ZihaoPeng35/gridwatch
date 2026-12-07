"""Offline checks for models/snowflake (no Snowflake account needed).

- every statement splits and parses with sqlglot (Snowflake dialect); admin statements sqlglot does
  not model (GRANT, SHOW, DESC, ALTER ...) may parse as a generic Command
- DML inside Snowflake Scripting bodies ($$ ... $$) parses too (binds replaced)
- the splitter keeps $$ blocks, strings and comments intact
- templating resolves every {{...}}; the dry run renders with no placeholder left
- STAGE / DW column names match lake.contracts.GOLD; table map keys match the contract
"""

from __future__ import annotations

import contextlib
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SQL_DIR = ROOT / "models" / "snowflake"
sys.path.insert(0, str(SQL_DIR))
sys.path.insert(0, str(ROOT))

import deploy  # noqa: E402

from lake.contracts import GOLD, STREAM_BATCHES, TEMP_REGIMES  # noqa: E402

sqlglot = pytest.importorskip("sqlglot")
from sqlglot import exp  # noqa: E402

VALUES = {
    "BUCKET": "example-landing",
    "LOADER_PUBLIC_KEY": "A" * 392,
    "RO_PUBLIC_KEY": "B" * 392,
    **deploy.DEFAULTS,
}
# Statements sqlglot may legitimately treat as an opaque Command.
COMMAND_OK = re.compile(
    r"^(GRANT|SHOW|DESC|DESCRIBE|LIST|USE|ALTER|CREATE\s+(ROLE|USER|RESOURCE|WAREHOUSE|DATABASE|SCHEMA|"
    r"STORAGE|STAGE|FILE|OR\s+REPLACE\s+(TASK|FILE))|EXECUTE)\b",
    re.I,
)
MUST_PARSE = re.compile(r"^(SELECT|WITH|INSERT|UPDATE|MERGE|DELETE)\b", re.I)
LINEAGE_STAGE = {"RUN_ID", "FILE_NAME", "FILE_ROW", "LOADED_AT", "LOAD_ID", "MERGE_ID", "MERGED_AT"}
LINEAGE_DW = {"RUN_ID", "LOAD_ID", "LOADED_AT"}
GOLD_SPECS = {**GOLD, STREAM_BATCHES.name: STREAM_BATCHES}
DW_TABLE = {
    "ba_hour": "FACT_BA_HOUR",
    "nyiso_zone_hour": "FACT_NYISO_ZONE_HOUR",
    "node_price_hour": "FACT_NODE_PRICE_HOUR",
    "ba_error_norm": "BA_ERROR_NORM",
    "ba_quality": "BA_QUALITY",
    "live_alerts": "FACT_LIVE_ALERT",
    "stream_batches": "FACT_STREAM_BATCH",
}
DW_EXTRA = {  # warehouse columns beyond Gold + lineage
    "FACT_BA_HOUR": {"BA_SK", "DATE_KEY", "HOUR_KEY"},
    "FACT_NYISO_ZONE_HOUR": {"ZONE_SK", "DATE_KEY", "HOUR_KEY", "REGIME_KEY"},
    "FACT_NODE_PRICE_HOUR": {"NODE_SK", "DATE_KEY", "HOUR_KEY"},
}


def sql_files():
    return deploy.sql_files(["all"])


def rendered(path: Path) -> str:
    return deploy.render(path.read_text(encoding="utf-8"), VALUES)


def all_statements():
    return [(f.name, s) for f in sql_files() for s in deploy.split_statements(rendered(f))]


def bare(stmt: str) -> str:
    return deploy.strip_comments(stmt).strip()


def create_tables() -> dict[str, list[str]]:
    """FQN (upper) -> column names, from every CREATE TABLE statement."""
    out = {}
    for _, stmt in all_statements():
        if not re.match(r"CREATE\s+TABLE", bare(stmt), re.I):
            continue
        tree = sqlglot.parse_one(bare(stmt), read="snowflake")
        table = tree.find(exp.Table)
        name = ".".join(p.name for p in table.parts).upper()
        cols = [c.name.upper() for c in tree.find_all(exp.ColumnDef)]
        out[name] = cols
    return out


# --------------------------------------------------------------------------- splitter
def test_splitter_keeps_dollar_blocks_strings_and_comments():
    sql = """
    -- a comment; with a semicolon
    CREATE PROCEDURE p() RETURNS INT LANGUAGE SQL AS
    $$
    BEGIN
      LET x := 'a;b';
      RETURN 1;
    END;
    $$;
    SELECT 'it''s; fine', "we;ird" FROM t /* block; comment */;
    SELECT '\\';' AS esc;
    ;;
    """
    stmts = deploy.split_statements(sql)
    assert len(stmts) == 3
    assert stmts[0].endswith("$$") and "RETURN 1;" in stmts[0]
    assert "it''s; fine" in stmts[1] and '"we;ird"' in stmts[1]
    assert stmts[2] == "SELECT '\\';' AS esc"  # backslash-escaped quote stays inside the string


def test_splitter_drops_comment_only_statements():
    assert deploy.split_statements("-- only a comment\n;\n/* x */;") == []


def test_every_sql_file_splits_into_balanced_statements():
    for f in sql_files():
        for stmt in deploy.split_statements(rendered(f)):
            assert stmt.count("$$") % 2 == 0, (f.name, deploy.first_line(stmt))


# --------------------------------------------------------------------------- templating
def test_render_replaces_all_placeholders():
    for f in sql_files():
        text = rendered(f)
        assert not deploy.placeholders(text), f.name
        assert "{{" not in text, f.name


def test_render_fails_on_missing_variable():
    with pytest.raises(KeyError, match="BUCKET"):
        deploy.render("URL = 'gcs://{{BUCKET}}/x'", {})


def test_render_rejects_bad_bucket_and_quotes():
    with pytest.raises(ValueError):
        deploy.render("{{BUCKET}}", {"BUCKET": "Bad_Bucket!"})
    with pytest.raises(ValueError):
        deploy.render("{{TASK_SCHEDULE}}", {"TASK_SCHEDULE": "5 MINUTE'; DROP"})


def test_resolve_vars_precedence():
    env = {"GRIDWATCH_BUCKET": "from-env", "GRIDWATCH_TASK_SCHEDULE": "60 MINUTE"}
    values = deploy.resolve_vars({"BUCKET": "from-cli"}, env=env, names=["BUCKET"])
    assert values["BUCKET"] == "from-cli"
    assert values["TASK_SCHEDULE"] == "60 MINUTE"
    assert values["CREDIT_QUOTA"] == "50"


def test_dry_run_renders_without_placeholders(capsys):
    rc = deploy.main(
        [
            "apply",
            "--dry-run",
            "--files",
            "01,02,03,04,05,06,90,99",
            "--var",
            "BUCKET=example-landing",
        ]
    )
    out = capsys.readouterr().out
    assert rc == 0
    assert "{{" not in out and "gcs://example-landing/exports/" in out
    assert "SCHEDULE = '15 MINUTE'" in out


def test_dry_run_default_files_skip_bootstrap_and_teardown(capsys):
    assert deploy.main(["--dry-run", "--var", "BUCKET=example-landing"]) == 0
    out = capsys.readouterr().out
    assert "-- ===== 00_bootstrap.sql" not in out and "-- ===== 99_teardown.sql" not in out
    assert "-- ===== 90_reconcile.sql" in out


def test_dry_run_reports_missing_bucket(capsys, monkeypatch):
    monkeypatch.delenv("GRIDWATCH_BUCKET", raising=False)
    assert deploy.main(["apply", "--dry-run", "--files", "01"]) == 2
    assert "BUCKET" in capsys.readouterr().err


def test_render_bootstrap_reads_public_keys(tmp_path, capsys):
    body = "MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA" + "x" * 300
    pem = (
        "-----BEGIN PUBLIC KEY-----\n"
        + "\n".join(body[i : i + 64] for i in range(0, len(body), 64))
        + "\n-----END PUBLIC KEY-----\n"
    )
    (tmp_path / "gridwatch_loader.pub").write_text(pem)
    (tmp_path / "gridwatch_ro.pub").write_text(pem.replace("x", "y"))
    out = tmp_path / "out" / "bootstrap.sql"
    rc = deploy.main(["render-bootstrap", "--key-dir", str(tmp_path), "--out", str(out)])
    assert rc == 0
    text = out.read_text()
    assert f"RSA_PUBLIC_KEY = '{body}'" in text
    assert "BEGIN PUBLIC KEY" not in text and "{{" not in text
    assert "CREDIT_QUOTA = 50" in text


def test_public_key_body_refuses_private_key(tmp_path):
    p = tmp_path / "k.p8"
    p.write_text("-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----\n")
    with pytest.raises(ValueError, match="PRIVATE"):
        deploy.public_key_body(p)


# --------------------------------------------------------------------------- parsing
def test_every_statement_parses_with_sqlglot():
    for fname, stmt in all_statements():
        if "$$" in stmt:
            continue  # checked loosely below
        sql = bare(stmt)
        if MUST_PARSE.match(sql) or re.match(r"CREATE\s+(TABLE|OR\s+REPLACE\s+VIEW)", sql, re.I):
            tree = sqlglot.parse_one(sql, read="snowflake")
            assert not isinstance(tree, exp.Command), (fname, deploy.first_line(stmt))
        else:
            assert COMMAND_OK.match(sql), (fname, deploy.first_line(stmt))
            # e.g. DESC USER: an admin command sqlglot does not model
            with contextlib.suppress(sqlglot.errors.ParseError):
                sqlglot.parse_one(sql, read="snowflake")


BIND = re.compile(r"(?<![\w:\"')]):([A-Za-z_]\w*)")
SELECT_INTO = re.compile(r"\bINTO\s+:\w+(\s*,\s*:\w+)*", re.I)


def scripting_dml():
    """(file, statement) for DML inside $$ bodies, with binds replaced by literals."""
    out = []
    for fname, stmt in all_statements():
        for body in re.findall(r"\$\$(.*?)\$\$", stmt, flags=re.S):
            for piece in deploy.split_statements(body):
                sql = bare(piece)
                sql = re.sub(r"^((BEGIN|DECLARE)\b\s*)+", "", sql, flags=re.I)
                if re.match(r"TRANSACTION\b", sql, re.I) or not MUST_PARSE.match(sql):
                    continue
                if re.match(r"(SELECT|WITH)\b", sql, re.I):
                    sql = SELECT_INTO.sub("", sql)
                sql = BIND.sub("'bind'", sql)
                out.append((fname, sql))
    return out


def test_scripting_bodies_have_dml():
    names = {f for f, _ in scripting_dml()}
    assert {"04_load_procs.sql", "90_reconcile.sql"} <= names
    assert len(scripting_dml()) >= 30


@pytest.mark.parametrize("fname,sql", scripting_dml())
def test_scripting_dml_parses(fname, sql):
    tree = sqlglot.parse_one(sql, read="snowflake")
    assert not isinstance(tree, exp.Command), (fname, sql[:120])


def test_load_procs_are_create_or_replace():
    for fname, stmt in all_statements():
        sql = bare(stmt)
        if re.match(r"CREATE\b.*\b(PROCEDURE|FUNCTION|VIEW|TASK)\b", sql.split("\n")[0], re.I):
            assert re.match(r"CREATE\s+OR\s+REPLACE", sql, re.I), (fname, deploy.first_line(stmt))
        if re.match(r"CREATE\s+(TABLE|SCHEMA|DATABASE|WAREHOUSE|ROLE|USER|STAGE)\b", sql, re.I):
            assert "IF NOT EXISTS" in sql.upper(), (fname, deploy.first_line(stmt))


# --------------------------------------------------------------------------- contract
def gold_columns(spec) -> list[str]:
    return [c.upper() for c, _ in spec.keys + spec.values + spec.extra]


@pytest.mark.parametrize("gold", sorted(GOLD_SPECS))
def test_stage_table_mirrors_gold_export(gold):
    tables = create_tables()
    cols = tables[f"GRIDWATCH.STAGE.{gold.upper()}"]
    assert cols[: len(gold_columns(GOLD_SPECS[gold]))] == gold_columns(GOLD_SPECS[gold])
    assert set(cols) - set(gold_columns(GOLD_SPECS[gold])) == LINEAGE_STAGE


@pytest.mark.parametrize("gold", sorted(GOLD_SPECS))
def test_dw_table_has_every_gold_column(gold):
    dw = DW_TABLE[gold]
    cols = set(create_tables()[f"GRIDWATCH.DW.{dw}"])
    expected = set(gold_columns(GOLD_SPECS[gold]))
    assert expected <= cols, expected - cols
    assert cols - expected == LINEAGE_DW | DW_EXTRA.get(dw, set())


def test_ops_tables_have_contract_columns():
    tables = create_tables()
    assert {"TABLE_NAME", "RUN_ID", "FILE_NAME", "ROWS_LOADED", "ROWS_MERGED", "LOADED_AT"} <= set(
        tables["GRIDWATCH.OPS.LOAD_LOG"]
    )
    assert {
        "CHECK_NAME",
        "RUN_ID",
        "SOURCE_VALUE",
        "WAREHOUSE_VALUE",
        "DIFF",
        "PASSED",
        "CHECKED_AT",
    } <= set(tables["GRIDWATCH.OPS.RECONCILIATION"])


def test_dims_have_contract_columns():
    tables = create_tables()
    scd2 = {"VALID_FROM", "VALID_TO", "IS_CURRENT"}
    want = {
        "DIM_BA": {
            "BA_SK",
            "BA_CODE",
            "BA_NAME",
            "REGION_CODE",
            "TIME_ZONE",
            "PUBLISHES_FORECAST",
            "IS_REGION",
        }
        | scd2,
        "DIM_NYISO_ZONE": {"ZONE_SK", "PTID", "ZONE_NAME", "ISOLF_NAME"} | scd2,
        "DIM_PRICE_NODE": {
            "NODE_SK",
            "PTID",
            "NODE_NAME",
            "LEVEL",
            "FIRST_SEEN_UTC",
            "LAST_SEEN_UTC",
        }
        | scd2,
        "DIM_WEATHER_POINT": {
            "POINT_SK",
            "POINT_ID",
            "PLACE_NAME",
            "STATE",
            "LAT",
            "LON",
            "CENSUS_GEOID",
        },
        "BRIDGE_BA_WEATHER": {
            "BA_SK",
            "POINT_SK",
            "VALID_FROM",
            "POPULATION",
            "WEIGHT",
            "CENSUS_VINTAGE",
        }
        | scd2,
        "DIM_DATE": {
            "DATE_KEY",
            "DATE",
            "YEAR",
            "MONTH",
            "DAY",
            "DOW",
            "IS_WEEKEND",
            "SEASON",
            "IS_US_HOLIDAY",
        },
        "DIM_HOUR": {"HOUR_KEY", "IS_PEAK", "DAYPART"},
        "DIM_TEMP_REGIME": {"REGIME_KEY", "LABEL", "LOW_F", "HIGH_F"},
    }
    for table, cols in want.items():
        assert cols <= set(tables[f"GRIDWATCH.DW.{table}"]), table


def test_temp_regimes_match_contract():
    text = (SQL_DIR / "02_dims.sql").read_text(encoding="utf-8")
    rows = re.findall(r"\((\d), '([^']+)', (NULL|[\d.]+), (NULL|[\d.]+)\)", text)
    parsed = [
        (int(k), label, None if lo == "NULL" else float(lo), None if hi == "NULL" else float(hi))
        for k, label, lo, hi in rows
    ]
    assert tuple(parsed) == TEMP_REGIMES


def test_gold_table_map_matches_contract():
    text = (SQL_DIR / "03_facts.sql").read_text(encoding="utf-8")
    rows = re.findall(
        r"\('(\w+)',\s*'(\w+)',\s*'(\w+)',\s*'([\w,]+)',\s*'(\w+)',\s*'(\w+)',\s*'(\w+)',"
        r"\s*'(\w+)',\s*(\d),\s*(TRUE|FALSE)\)",
        text,
    )
    assert {r[0] for r in rows} == set(GOLD_SPECS)
    for gold, stage, dw, keys, event, version, main, proc, _order, _nullable in rows:
        spec = GOLD_SPECS[gold]
        assert stage == gold.upper() and dw == DW_TABLE[gold]
        assert keys.split(",") == [k.upper() for k in spec.key_names]
        assert event == spec.event_col.upper()
        cols = gold_columns(spec)
        assert version in cols and main in cols
        assert f"PROCEDURE GRIDWATCH.OPS.{proc}(" in (SQL_DIR / "04_load_procs.sql").read_text()


@pytest.mark.parametrize("gold", sorted(GOLD_SPECS))
def test_merge_proc_inserts_every_gold_column_and_dedupes(gold):
    text = (SQL_DIR / "04_load_procs.sql").read_text(encoding="utf-8")
    dw = DW_TABLE[gold]
    m = re.search(rf"MERGE INTO GRIDWATCH\.DW\.{dw} t(.*?)v_n := SQLROWCOUNT", text, re.S)
    assert m, dw
    merge = m.group(1)
    insert_cols = re.search(r"WHEN NOT MATCHED THEN INSERT \((.*?)\)", merge, re.S).group(1)
    names = {c.strip().upper() for c in insert_cols.split(",")}
    assert set(gold_columns(GOLD_SPECS[gold])) <= names
    keys = ", ".join(k.upper() for k in GOLD_SPECS[gold].key_names)
    assert f"PARTITION BY {keys}" in re.sub(r"\s+", " ", merge), "source not deduped on key"


def test_cleared_alerts_are_deleted_over_the_whole_alert_window():
    text = (SQL_DIR / "04_load_procs.sql").read_text(encoding="utf-8")
    proc = text.split("PROCEDURE GRIDWATCH.OPS.MERGE_LIVE_ALERTS(")[1].split("$$;")[0]
    delete = re.sub(r"\s+", " ", proc.split("DELETE FROM GRIDWATCH.DW.FACT_LIVE_ALERT")[1])
    # the manifest's window start, not the range of the rows that still stand
    assert 'm.RAW:"window_start"' in delete and "m.TABLE_NAME = 'live_alerts'" in delete
    assert "t.UPDATED_UTC < r.VER" in delete


def test_copy_uses_parquet_pattern_and_match_by_name():
    text = (SQL_DIR / "04_load_procs.sql").read_text(encoding="utf-8")
    assert "PATTERN = ''.*[.]parquet''" in text
    assert "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE" in text
    assert "SCHEDULE = '{{TASK_SCHEDULE}}'" in (SQL_DIR / "05_tasks.sql").read_text()


def test_no_account_identifiers_or_secrets_in_sql():
    for f in sql_files():
        text = f.read_text(encoding="utf-8")
        assert not re.search(r"[a-z0-9-]+\.snowflakecomputing\.com", text, re.I), f.name
        assert "PRIVATE KEY" not in text and "PASSWORD =" not in text.upper(), f.name


# --------------------------------------------------------------- reconcile.py / keypair.py
def _load(path: Path, name: str):
    import importlib.util

    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_reconcile_report_and_evidence(tmp_path):
    from datetime import UTC, datetime

    rec = _load(ROOT / "tools" / "reconcile.py", "gw_reconcile")
    t1, t2 = datetime(2026, 11, 28), datetime(2026, 12, 6)
    latest = [("ba_hour", "r2", t2), ("live_alerts", "r2", t2), ("node_price_hour", "r1", t1)]
    # oldest run first: the newest run's results must be written last (app shows the latest)
    assert rec.plan_runs(latest, None) == ["r1", "r2"]
    assert rec.plan_runs([], None) == [rec.GLOBAL_RUN]
    assert rec.plan_runs([("ba_hour", "r2", t2)], ["x", "x", "y"]) == ["x", "y"]
    pairs = {(tb, r) for tb, r, _ in latest}

    def check(name, table, run):
        return {"CHECK_NAME": name, "TABLE_NAME": table, "RUN_ID": run}

    # an old run's per-table check for a table that a newer run has since changed: not counted
    assert not rec.counts(check("ba_hour.dw_range_rows", "ba_hour", "r1"), pairs)
    assert rec.counts(check("ba_hour.dw_range_rows", "ba_hour", "r2"), pairs)
    assert rec.counts(check("node_price_hour.rows", "node_price_hour", "r1"), pairs)
    # global checks always count, whichever run carried them
    assert rec.counts(check("FACT_BA_HOUR.duplicate_keys", "ba_hour", "r1"), pairs)
    assert rec.counts(check("DIM_BA.scd2_overlaps", "balancing_authority", "r1"), pairs)
    # explicit --run-id: everything counts
    assert rec.counts(check("ba_hour.dw_range_rows", "ba_hour", "r1"), None)
    rows = [
        ("ba_hour.rows", "ba_hour", "r2", "10", "10", 0.0, True, "d", datetime(2026, 12, 1), "c1"),
        ("ba_hour.sum(DEMAND_MW)", "ba_hour", "r2", "5.5", "5.0", -0.5, False, "d", None, "c1"),
    ]
    records = [rec.to_record(r) for r in rows]
    table = rec.format_table(records)
    assert "PASS" in table and "FAIL" in table and "2 checks, 1 passed, 1 failed" in table
    jpath, cpath = rec.write_evidence(records, tmp_path / "ev", datetime(2026, 12, 2, tzinfo=UTC))
    assert jpath.name == "reconciliation_20261202.json" and cpath.suffix == ".csv"
    import json

    summary = json.loads(jpath.read_text())
    assert summary["checks"] == 2 and summary["failed"] == 1 and summary["runs"] == ["r2"]
    assert cpath.read_text().splitlines()[0].startswith("CHECK_NAME,TABLE_NAME,RUN_ID")


def test_keypair_generates_matching_statement(tmp_path):
    pytest.importorskip("cryptography")
    kp = _load(SQL_DIR / "keypair.py", "gw_keypair")
    assert kp.main(["--user", "GRIDWATCH_RO_SVC", "--name", "t", "--dir", str(tmp_path)]) == 0
    pub = (tmp_path / "t.pub").read_bytes()
    assert (tmp_path / "t.p8").read_bytes().startswith(b"-----BEGIN PRIVATE KEY-----")
    sql = kp.alter_user_sql("GRIDWATCH_RO_SVC", pub)
    assert sql == f"ALTER USER GRIDWATCH_RO_SVC SET RSA_PUBLIC_KEY = '{kp.public_body(pub)}';"
    assert deploy.public_key_body(tmp_path / "t.pub") == kp.public_body(pub)
    assert kp.fingerprint(pub).startswith("SHA256:")
    # never overwrite silently, never inside the repo
    assert kp.main(["--user", "U", "--name", "t", "--dir", str(tmp_path)]) == 2
    assert kp.main(["--user", "U", "--name", "t", "--dir", str(ROOT / "data")]) == 2
