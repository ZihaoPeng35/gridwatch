"""lake.contracts: names, DDL and the shared MERGE text that streaming and batch both use."""

import pytest

from lake import contracts as c


def test_names_follow_the_contract():
    assert c.schema("silver") == "workspace.gridwatch_silver"
    assert c.volume_root() == "/Volumes/workspace/gridwatch_bronze/landing"
    assert c.SILVER["eia_ba_hour"].fqn() == "workspace.gridwatch_silver.eia_ba_hour"
    with pytest.raises(ValueError):
        c.schema("platinum")


def test_every_silver_table_has_revision_columns_and_gold_does_not():
    for spec in c.SILVER.values():
        names = [n for n, _ in spec.columns]
        assert names[-6:] == [n for n, _ in c.REVISION_COLUMNS]
        assert len(names) == len(set(names)), spec.name
    for spec in c.GOLD.values():
        assert "revision_count" not in spec.key_names
        assert "as_of_utc" not in [n for n, _ in spec.columns]


def test_ddl_partitions_the_big_price_table():
    ddl = c.SILVER["nyiso_lbmp_5min"].ddl()
    assert "PARTITIONED BY (interval_month)" in ddl and "USING DELTA" in ddl


def test_merge_dedupes_and_updates_only_on_change():
    spec = c.SILVER["nyiso_load_5min"]
    sql = c.merge_sql("tgt", "src", spec)
    assert "ROW_NUMBER() OVER (PARTITION BY ptid, interval_utc" in sql
    assert "ORDER BY as_of_utc DESC, row_num DESC" in sql
    assert "s.as_of_utc >= t.as_of_utc" in sql
    assert "NOT (t.load_mw <=> s.load_mw)" in sql
    assert "t.revision_count = t.revision_count + 1" in sql


def test_partial_sources_never_null_out_values():
    sql = c.merge_sql("tgt", "src", c.SILVER["eia_ba_hour"])
    assert "t.demand_imputed_mw = coalesce(s.demand_imputed_mw, t.demand_imputed_mw)" in sql
    assert "NOT (t.demand_mw <=> coalesce(s.demand_mw, t.demand_mw))" in sql


def test_merge_prune_predicate_and_gold_upsert():
    spec = c.SILVER["nyiso_lbmp_5min"]
    sql = c.merge_sql("tgt", "src", spec, prune="t.interval_month IN ('2026-11')")
    assert "AND t.interval_month IN ('2026-11')" in sql
    with pytest.raises(ValueError):
        c.merge_sql("tgt", "src", c.GOLD["ba_hour"])
    up = c.upsert_sql("tgt", "src", c.GOLD["ba_hour"])
    assert "WHEN MATCHED THEN UPDATE SET" in up and "t.ba_code = s.ba_code" not in up


@pytest.mark.parametrize(
    ("temp", "key"), [(None, None), (-5.0, 1), (20.0, 2), (49.9, 3), (65.0, 5), (95.0, 7)]
)
def test_regime_key_bounds(temp, key):
    assert c.regime_key(temp) == key


def test_regime_sql_matches_python_boundaries():
    sql = c.regime_sql("t")
    assert sql.startswith("CASE WHEN t < 20.0 THEN 1") and "WHEN t >= 90.0 THEN 7" in sql


def test_all_ddl_creates_schemas_volumes_and_tables():
    stmts = c.all_ddl()
    assert sum(s.startswith("CREATE SCHEMA") for s in stmts) == 4
    assert sum(s.startswith("CREATE VOLUME") for s in stmts) == 2
    assert sum(s.startswith("CREATE TABLE") for s in stmts) == len(c.SILVER) + len(c.GOLD) + 1
