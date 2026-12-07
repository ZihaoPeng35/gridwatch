"""Static checks on the Spark SQL that the live stream and batch run on Databricks.

Spark itself is exercised on Databricks (local Windows Spark cannot write Delta without
winutils); here every statement must parse as Databricks SQL and produce exactly the columns
of its contract.
"""

import pytest

sqlglot = pytest.importorskip("sqlglot")

from lake import contracts as c  # noqa: E402
from lake import gold  # noqa: E402
from streaming import pipeline  # noqa: E402

N = gold.Names()
START, END = "(current_timestamp() - INTERVAL 72 HOURS)", "(current_timestamp())"


def _parse(sql: str):
    return sqlglot.parse_one(sql, read="databricks")


def _output_columns(sql: str) -> list[str]:
    """Output column names of a SELECT (for a UNION, of its first branch)."""
    select = _parse(sql)
    while isinstance(select, sqlglot.exp.Union):
        select = select.left
    return [e.alias_or_name for e in select.expressions]


@pytest.mark.parametrize("stream", pipeline.STREAMS, ids=lambda s: s.name)
def test_stream_select_matches_merge_source_columns(stream):
    spec = c.SILVER[stream.silver]
    cols = _output_columns(stream.select)
    assert cols == c.source_columns(spec)


@pytest.mark.parametrize(
    ("table", "sql"),
    [
        ("ba_hour", gold.ba_hour_select(N, START, END)),
        ("nyiso_zone_hour", gold.nyiso_zone_hour_select(N, START, END)),
        ("node_price_hour", gold.node_price_hour_select(N, START, END)),
        ("ba_quality", gold.ba_quality_select(N)),
        ("ba_error_norm", gold.ba_error_norm_select(N, START)),
    ],
)
def test_gold_selects_produce_the_contract_columns(table, sql):
    spec = c.GOLD[table]
    cols = _output_columns(sql)
    assert cols == [n for n, _ in spec.keys + spec.values + spec.extra]


def test_live_alerts_select_and_merge_parse():
    sel = gold.live_alerts_select(N, START)
    cols = _output_columns(sel)
    spec = c.GOLD["live_alerts"]
    assert set(cols) - {"is_alert"} == {n for n, _ in spec.keys + spec.values + spec.extra}
    _parse(gold.live_alerts_merge("t", "s"))


def test_merge_and_ddl_statements_parse():
    for spec in c.SILVER.values():
        _parse(c.merge_sql(spec.fqn(), "silver_src", spec, prune="t.x >= TIMESTAMP '2026-01-01'"))
    for spec in c.GOLD.values():
        _parse(c.upsert_sql(spec.fqn(), "gold_src", spec))
    for stmt in c.all_ddl():
        if not stmt.startswith("CREATE VOLUME"):
            _parse(stmt)


def test_regional_totals_never_reach_gold():
    sql = gold.ba_hour_select(N, START, END)
    assert "'US48'" in sql and "NOT coalesce(e.is_region, false)" in sql


def test_rt_intervals_stay_inside_the_window():
    # interval_end_utc in (start, end] maps to hour_start_utc in [start, end). Reading up to
    # end + 5 min emitted a one-interval row for the hour starting at `end`, outside the MERGE
    # prune, which then duplicated (or, after a dedupe, replaced) the full hour.
    for select in (gold.nyiso_zone_hour_select, gold.node_price_hour_select):
        sql = select(N, START, END)
        assert f"interval_end_utc > {START} AND interval_end_utc <= {END}" in sql


def test_gold_window_is_on_whole_hours():
    start, end = pipeline.gold_window(72)
    assert start.startswith("date_trunc('HOUR'") and end.startswith("date_trunc('HOUR'")
    _parse(f"SELECT {start}, {end}")


def test_stream_log_is_exported_on_its_own_version_column():
    spec, version = pipeline.export_spec("stream_batches")
    assert spec is c.STREAM_BATCHES and version == "processed_utc"
    assert pipeline.export_spec("ba_hour") == (c.GOLD["ba_hour"], "updated_utc")
    for table, (tcol, measures) in {**pipeline.EXPORT_TABLES, **pipeline.STREAM_LOG_EXPORT}.items():
        cols = {n for n, _ in pipeline.export_spec(table)[0].columns}
        assert tcol in cols and set(measures) <= cols


def test_alert_window_start_goes_into_the_live_alerts_manifest():
    from datetime import datetime

    # a whole hour, 48 h back: the run recomputes every alert from here on
    start = pipeline.alerts_window_start(datetime(2026, 12, 7, 17, 27, 46))
    assert start == datetime(2026, 12, 5, 17, 0)
    _parse(f"SELECT {pipeline._sql_ts(start)}")
