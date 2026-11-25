"""Static checks on the history batch SQL (batch/history.py, batch/eda.py).

Spark runs on Databricks; here every statement must parse as Databricks SQL, every Silver
shaping SELECT must output exactly the MERGE source columns of its contract, and the
file-name planning and DST rule are checked in plain Python.
"""

from datetime import UTC, date, datetime

import pytest

sqlglot = pytest.importorskip("sqlglot")

from batch import eda, history  # noqa: E402
from lake import contracts as c  # noqa: E402
from lake import gold  # noqa: E402

N = gold.Names()


def _parse(sql: str):
    return sqlglot.parse_one(sql, read="databricks")


def _output_columns(sql: str) -> list[str]:
    select = _parse(sql)
    while isinstance(select, sqlglot.exp.Union):
        select = select.left
    return [e.alias_or_name for e in select.expressions]


@pytest.mark.parametrize("src", history.SOURCES.values(), ids=lambda s: s.name)
def test_silver_select_matches_merge_source_columns(src):
    spec = c.SILVER[src.silver]
    assert _output_columns(history.silver_select(src)) == c.source_columns(spec)


@pytest.mark.parametrize(
    "src", [s for s in history.SOURCES.values() if s.kind == "nyiso_csv"], ids=lambda s: s.name
)
def test_nyiso_resolution_sql_parses_and_keeps_bronze_columns(src):
    sql = history.nyiso_resolved_sql(src)
    _parse(sql)
    _parse(history.parse_stats_sql())
    assert "PARTITION BY _file" in sql
    assert ("_file, name, wall" in sql) == (src.entity == "name")


@pytest.mark.parametrize("spec", c.SILVER.values(), ids=lambda s: s.name)
def test_write_statements_parse(spec):
    lo, hi = datetime(2024, 1, 1), datetime(2024, 12, 31, 23)
    months = ("2024-01", "2024-02") if spec.partition_by else ()
    target = spec.fqn()
    _parse(history.insert_new_sql(target, "silver_src", spec))
    _parse(history.chunk_stats_sql(spec))
    _parse(history.target_rows_sql(target, spec, lo, hi, months))
    _parse(c.merge_sql(target, "silver_src", spec, history.merge_prune(spec, lo, hi, months)))


def test_insert_columns_match_table_columns():
    for spec in c.SILVER.values():
        ins = _parse(history.insert_new_sql(spec.fqn(), "s", spec))
        cols = [e.name for e in ins.this.expressions]
        assert sorted(cols) == sorted(n for n, _ in spec.columns)
        select = ins.expression
        assert len(select.expressions) == len(cols)


@pytest.mark.parametrize("table", ["ba_quality", "ba_error_norm"])
def test_gold_overwrite_parses(table):
    sql = history.gold_overwrite_sql(table, N, "workspace", "gridwatch")
    _parse(sql)
    assert sql.startswith(f"INSERT OVERWRITE TABLE workspace.gridwatch_gold.{table}")


def test_gold_yearly_selects_parse_with_year_windows():
    windows = history.gold_year_windows(2015, 2026)
    assert windows[0] == (
        "2015",
        "TIMESTAMP '2015-01-01 00:00:00'",
        "TIMESTAMP '2016-01-01 00:00:00'",
    )
    _, start, end = windows[-1]
    for table, build in history.GOLD_YEARLY.items():
        spec = c.GOLD[table]
        assert _output_columns(build(N, start, end)) == [
            n for n, _ in spec.keys + spec.values + spec.extra
        ]
    assert history.GOLD_ORDER.index("ba_quality") < history.GOLD_ORDER.index("ba_hour")
    assert history.GOLD_ORDER[-1] == "ba_error_norm"


def test_bronze_ddl_parses():
    for s in history.SOURCES.values():
        _parse(
            f"CREATE TABLE IF NOT EXISTS b.{s.bronze} ({s.bronze_columns}, {history.META_COLS}) "
            "USING DELTA PARTITIONED BY (_chunk)"
        )


def test_eda_queries_parse():
    qs = eda.queries()
    assert {"rows_per_table_year", "abs_pct_error_by_ba", "congestion_sign"} <= set(qs)
    for name, (section, sql) in qs.items():
        assert section in {"shape", "distributions", "missing", "outliers", "surprises"}, name
        _parse(sql)


# --------------------------------------------------------------------------- file planning


def test_file_ref_and_chunks():
    pal = history.SOURCES["nyiso_pal"]
    gen = history.SOURCES["nyiso_realtime_gen"]
    root = "/Volumes/workspace/gridwatch_bronze/landing/bronze/history/nyiso"
    p1 = f"{root}/pal/2025/20250101pal_4f3e322e0cdc32a1.csv.gz"
    p2 = f"{root}/pal/2026/20261101pal_b96c13b561c7e901.csv.gz"
    assert history.file_ref(pal, p1).chunk == "2025"
    assert history.file_ref(pal, f"{root}/pal/2025/notes.txt") is None
    g = f"{root}/realtime_gen/2024/20240215realtime_gen_0123456789abcdef.csv.gz"
    assert history.file_ref(gen, g).chunk == "2024-02"
    plan = history.plan_chunks(pal, [p2, p1], start="2025-01", end="2025-12")
    assert plan == {"2025": [p1]}

    eia = history.SOURCES["eia_balance"]
    e = "/x/EIA930_BALANCE_2015_Jul_Dec_865870fbaeb8cc82.csv.gz"
    ref = history.file_ref(eia, e)
    assert (ref.chunk, ref.first_month, ref.last_month) == ("2015_Jul_Dec", "2015-07", "2015-12")
    assert history.in_range(ref, "2015-10", None) and not history.in_range(ref, "2016-01", None)

    w = history.SOURCES["weather"]
    assert history.file_ref(w, "/x/CHI_TEST_2025_b794443eecc9d9c8.jsonl.gz").chunk == "2025"


def test_months_ago():
    assert history._months_ago(2, date(2026, 11, 25)) == "2026-09"
    assert history._months_ago(2, date(2026, 1, 5)) == "2025-11"


def test_dst_rule_matches_ingest_parser():
    """The SQL rule (both candidate offsets; first sighting = EDT) agrees with ingest.nyiso."""
    from zoneinfo import ZoneInfo

    from ingest import nyiso

    et = ZoneInfo("America/New_York")

    def sql_rule(wall: datetime, occ: int):
        from datetime import timedelta

        ok = []
        for h in (4, 5):
            utc = (wall + timedelta(hours=h)).replace(tzinfo=UTC)
            if utc.astimezone(et).replace(tzinfo=None) == wall:
                ok.append(h)
        if not ok:
            return None
        h = ok[0] if len(ok) == 1 else (4 if occ == 1 else 5)
        return wall + timedelta(hours=h)

    body = (
        b'"Time Stamp","Name","PTID","LBMP ($/MWHr)","Marginal Cost Losses ($/MWHr)",'
        b'"Marginal Cost Congestion ($/MWHr)"\n'
        b'"11/01/2026 00:55:00","CAPITL",61757,1,0,0\n'
        b'"11/01/2026 01:00:00","CAPITL",61757,1,0,0\n'
        b'"11/01/2026 01:00:00","CAPITL",61757,2,0,0\n'
        b'"11/01/2026 02:00:00","CAPITL",61757,3,0,0\n'
    )
    recs, _ = nyiso.parse(
        nyiso.DATASETS["realtime_zone"],
        body,
        source_file="x",
        fetched_at=datetime(2026, 11, 2, tzinfo=UTC),
    )
    occ: dict = {}
    for r in recs:
        wall = datetime.fromisoformat(r["ts_local"])
        occ[wall] = occ.get(wall, 0) + 1
        mine = sql_rule(wall, occ[wall])
        assert mine.strftime("%Y-%m-%dT%H:%M:%SZ") == r["ts_utc"]
    assert sql_rule(datetime(2026, 3, 8, 2, 30), 1) is None  # spring-forward gap


def test_header_matches_tolerates_truncation_not_drift():
    expected = [h for h, _, _ in history.SOURCES["nyiso_damlbmp_zone"].csv_columns]
    truncated = expected[:-1] + ["Marginal Cost Congestion ($/MWH"]
    assert history.header_matches(expected, expected)
    assert history.header_matches([chr(0xFEFF) + "Time Stamp", *expected[1:]], expected)
    assert history.header_matches(truncated, expected)
    assert not history.header_matches(expected[:-1], expected)
    swapped = [expected[0], expected[2], expected[1], *expected[3:]]
    assert not history.header_matches(swapped, expected)


def test_weather_kinds_keep_era5_apart_from_observations():
    sql = history.silver_select(history.SOURCES["weather"])
    assert "WHEN 'isd' THEN 'actual'" in sql and "ELSE 'era5' END AS kind" in sql
    assert "WHEN 'isd' THEN 'noaa_isd'" in sql


def test_gold_window_is_clamped_to_the_merge_prune():
    _, start, end = history.gold_year_windows(2025, 2025)[0]
    for table in history.GOLD_YEARLY:
        sql = history.gold_window_select(table, N, start, end)
        assert sql.rstrip().endswith(f"hour_start_utc >= {start} AND hour_start_utc < {end}")
        spec = c.GOLD[table]
        cols = _output_columns(sql)
        assert cols == ["*"] or cols == [n for n, _ in spec.keys + spec.values + spec.extra]
