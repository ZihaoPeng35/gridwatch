"""Tests for tools/check_numbers.py: the second-engine (Databricks Gold) recomputation of Q1-Q4.
Static checks on the Spark SQL plus the comparison logic on synthetic frames; no network."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

pd = pytest.importorskip("pandas")
sqlglot = pytest.importorskip("sqlglot")
from sqlglot import exp  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "tools"), str(ROOT / "app")]

import check_numbers as cn  # noqa: E402
import queries  # noqa: E402

CHECKS = cn.build_checks(queries.FULL_START, queries.WEATHER_START, "2026-11-21")


@pytest.mark.parametrize("check", CHECKS, ids=lambda c: c.name)
def test_each_check_runs_a_registered_app_query_with_valid_binds(check):
    assert check.query in queries.QUERIES
    params = queries.params_for(check.query, check.params)  # raises on an unknown bind
    assert params["end_date"] == "2026-11-21"


@pytest.mark.parametrize("check", CHECKS, ids=lambda c: c.name)
def test_gold_sql_reads_only_gold_and_names_columns_the_app_returns(check):
    gold = sqlglot.parse_one(check.gold_sql, read="databricks")
    tables = {f"{t.catalog}.{t.db}.{t.name}" for t in gold.find_all(exp.Table) if t.db}
    assert tables and all(t.startswith(cn.GOLD + ".") for t in tables), tables
    app_cols = set(sqlglot.parse_one(queries.sql_text(check.query), read="snowflake").named_selects)
    gold_cols = {c for c in gold.named_selects if c != "*"}
    assert set(check.keys) <= app_cols
    assert gold_cols - app_cols == set(), "Gold columns missing in the app query"
    assert check.coarse <= app_cols


def _check(**kw) -> cn.Check:
    return cn.Check("t", "test", "q1_ba_ranking", {}, ["K"], "", **kw)


def _frames():
    sf = pd.DataFrame({"K": ["A", "B"], "V": [0.1, 2.0], "R": [0.123457, 0.5]})
    gold = pd.DataFrame({"K": ["B", "A"], "V": [2.0, 0.1], "R": [0.5, 0.1234567]})
    return sf, gold


def test_compare_passes_on_equal_values_in_any_row_order():
    sf, gold = _frames()
    recs = cn.compare(_check(coarse={"R"}), sf, gold)
    assert [r["COLUMN"] for r in recs] == ["(keys)", "V", "R"]
    assert all(r["PASSED"] for r in recs)


def test_rounded_count_ratio_needs_the_coarse_tolerance():
    sf, gold = _frames()
    recs = {r["COLUMN"]: r for r in cn.compare(_check(), sf, gold)}
    assert not recs["R"]["PASSED"]  # 0.123457 vs 0.1234567 is > 1e-9 relative


def test_compare_fails_on_a_small_relative_difference():
    sf, gold = _frames()
    sf.loc[0, "V"] = 0.1 * (1 + 1e-6)
    recs = {r["COLUMN"]: r for r in cn.compare(_check(coarse={"R"}), sf, gold)}
    assert not recs["V"]["PASSED"] and recs["V"]["MAX_REL_DIFF"] == pytest.approx(1e-6)


def test_compare_fails_when_gold_is_zero_and_snowflake_is_not():
    sf, gold = _frames()
    gold.loc[gold.K == "A", "V"] = 0.0
    recs = {r["COLUMN"]: r for r in cn.compare(_check(coarse={"R"}), sf, gold)}
    assert not recs["V"]["PASSED"]


def test_compare_fails_on_missing_keys_and_one_sided_nulls():
    sf, gold = _frames()
    recs = cn.compare(_check(coarse={"R"}), sf, gold.iloc[:1])
    assert not recs[0]["PASSED"] and "only Snowflake ['A']" in recs[0]["DETAIL"]
    sf.loc[1, "V"] = None
    recs = {r["COLUMN"]: r for r in cn.compare(_check(coarse={"R"}), sf, gold)}
    assert not recs["V"]["PASSED"]
    both = sf.copy(), gold.copy()
    both[1].loc[both[1].K == "B", "V"] = None
    assert {r["COLUMN"]: r for r in cn.compare(_check(coarse={"R"}), *both)}["V"]["PASSED"]


def test_numeric_keys_match_across_int_and_float_spelling():
    sf = pd.DataFrame({"K": [1, 2], "V": [1.0, 2.0]})
    gold = pd.DataFrame({"K": [2.0, 1.0], "V": [2.0, 1.0]})
    assert all(r["PASSED"] for r in cn.compare(_check(), sf, gold))
