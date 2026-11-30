"""Reference data (models/reference/) and the Cloud SQL SCD2 functions (models/cloudsql/).

The CSV tests run everywhere. The SQL tests need a PostgreSQL 16 database and run only when
GRIDWATCH_PG_DSN is set, e.g. against a throwaway local container:
    docker run --rm -d --name gw-pg -e POSTGRES_PASSWORD=<choose-one> -p 55432:5432 postgres:16
    $env:GRIDWATCH_PG_DSN = "<a PostgreSQL URL for that container: user postgres, port 55432>"
They work inside one transaction that is rolled back, so they leave no rows behind.
"""

from __future__ import annotations

import csv
import os
import sys
from collections import defaultdict
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from lake.contracts import ISOLF_TO_ZONE  # noqa: E402
from models.reference import build_reference as br  # noqa: E402

REF = ROOT / "models" / "reference"


def rows(name: str) -> list[dict]:
    with (REF / name).open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


@pytest.fixture(scope="module")
def bas():
    return rows("balancing_authority.csv")


@pytest.fixture(scope="module")
def weights():
    return rows("ba_weather_weight.csv")


@pytest.fixture(scope="module")
def points():
    return rows("weather_point.csv")


# --------------------------------------------------------------------------- committed CSVs


def test_regions_match_poller_and_are_flagged(bas):
    from ingest.eia import REGIONS

    assert br.REGION_CODES == REGIONS
    assert {r["ba_code"] for r in bas if r["is_region"] == "true"} == set(REGIONS)


def test_ba_codes_unique_and_time_zones_iana(bas):
    from zoneinfo import ZoneInfo

    codes = [r["ba_code"] for r in bas]
    assert len(codes) == len(set(codes))
    for r in bas:
        ZoneInfo(r["time_zone"])  # raises if not a valid IANA name


def test_bas_seen_in_live_feed_are_present(bas):
    # 53 BAs answered the API on Nov 18 (docs/interfaces.md); all must be current versions.
    live = {
        "AECI", "AVA", "AZPS", "BANC", "BHBA", "BPAT", "CHPD", "CISO", "CPLE", "CPLW", "DOPD",
        "DUK", "EPE", "ERCO", "FMPP", "FPC", "FPL", "GCPD", "GVL", "HST", "IID", "IPCO", "ISNE",
        "JEA", "LDWP", "LGEE", "MISO", "NEVP", "NWMT", "NYIS", "PACE", "PACW", "PGE", "PJM",
        "PNM", "PSCO", "PSEI", "SC", "SCEG", "SCL", "SEC", "SOCO", "SPA", "SRP", "SWPP", "SWPW",
        "TAL", "TEC", "TEPC", "TIDC", "TPWR", "TVA", "WALC",
    }  # fmt: skip
    current = {r["ba_code"] for r in bas if not r["valid_to"]}
    assert len(live) == 53
    assert live <= current


def test_ba_versions_iso_and_ordered(bas):
    for r in bas:
        start = datetime.fromisoformat(r["valid_from"].replace("Z", "+00:00"))
        assert r["valid_from"].endswith("Z")
        if r["valid_to"]:
            assert datetime.fromisoformat(r["valid_to"].replace("Z", "+00:00")) > start
            assert r["retired_on"]
        if not r["active_from"]:
            assert r["valid_from"] == br.HISTORY_START


def test_footprint_handover_on_2026_04_01(bas):
    by = {r["ba_code"]: r for r in bas}
    # WACM (EIA "Arizona" = MST) closes at local midnight; SWPW/BHBA open the same day.
    assert by["WACM"]["valid_to"] == "2026-04-01T07:00:00Z"
    assert by["BHBA"]["valid_from"] == "2026-04-01T06:00:00Z"
    assert by["SWPW"]["active_from"] == "2026-04-01"


def test_weights_sum_to_one_per_ba_per_vintage(weights):
    sums = defaultdict(float)
    for w in weights:
        sums[(w["ba_code"], w["census_vintage"])] += float(w["weight"])
    assert sums
    for key, s in sums.items():
        assert abs(s - 1) < 1e-6, key


def test_two_vintages_and_valid_from_rule(weights):
    vintages = sorted({int(w["census_vintage"]) for w in weights})
    assert vintages == list(br.CENSUS_VINTAGES)
    for w in weights:
        v = int(w["census_vintage"])
        expected = br.HISTORY_START if v == vintages[0] else f"{v + 1}-07-01T00:00:00Z"
        assert w["valid_from"] == expected
    # same (ba, point) set in both vintages -> every pair has exactly one row per vintage
    pairs = defaultdict(set)
    for w in weights:
        pairs[int(w["census_vintage"])].add((w["ba_code"], w["point_id"]))
    assert pairs[vintages[0]] == pairs[vintages[1]]


def test_at_most_three_points_per_ba(weights):
    per = defaultdict(set)
    for w in weights:
        per[(w["ba_code"], w["census_vintage"])].add(w["point_id"])
    assert all(1 <= len(p) <= br.MAX_POINTS_PER_BA for p in per.values())


def test_no_region_gets_points_and_every_load_ba_has_one(bas, weights):
    regions = {r["ba_code"] for r in bas if r["is_region"] == "true"}
    weighted = {w["ba_code"] for w in weights}
    excluded = {r["ba_code"]: r["reason"] for r in rows("ba_weather_exclusions.csv")}
    assert not weighted & regions
    assert not weighted & set(excluded)
    assert all(excluded.values())
    for r in bas:
        if r["is_region"] == "false":
            assert r["ba_code"] in weighted or r["ba_code"] in excluded, r["ba_code"]
    # excluded = generation-only BAs, which never publish a forecast
    pub = {r["ba_code"]: r["publishes_forecast"] for r in bas}
    assert all(pub[c] == "false" for c in excluded)


def test_points_unique_in_us_and_referenced(points, weights):
    ids = [p["point_id"] for p in points]
    assert len(ids) == len(set(ids)) <= br.MAX_POINTS_TOTAL
    assert len({p["census_geoid"] for p in points}) == len(points)
    for p in points:
        assert 18 <= float(p["lat"]) <= 72 and -180 <= float(p["lon"]) <= -65, p
    assert {w["point_id"] for w in weights} == set(ids)


def test_point_ids_are_path_safe(points):
    from ingest.backfill import read_points

    text = (REF / "weather_point.csv").read_text(encoding="utf-8")
    assert len(read_points(text)) == len(points)


def test_nyiso_zones_cover_isolf(points):
    zones = rows("nyiso_zone.csv")
    assert len(zones) == 11
    assert len({z["ptid"] for z in zones}) == 11
    mapped = {z["isolf_name"]: z["zone_name"] for z in zones}
    # isolf has 11 zone columns + the NYISO total; the total has no PTID and no zone row.
    assert set(mapped) | {"NYISO"} == set(ISOLF_TO_ZONE)
    assert all(ISOLF_TO_ZONE[i] == z for i, z in mapped.items())
    assert {z["ptid"] for z in zones} == {str(p) for p in range(61752, 61763)}


# --------------------------------------------------------------------------- build logic


def test_build_weights_math():
    ba_rows = [
        {"ba_code": "AAA", "is_region": False},
        {"ba_code": "RRR", "is_region": True},
    ]
    p1 = br.Place("0100001", "AL", "One", 33.0, -86.0)
    p2 = br.Place("0100002", "AL", "Two", 34.0, -87.0)
    places = {("AL", "One"): p1, ("AL", "Two"): p2}
    mapping = [
        {"ba_code": "AAA", "place_name": "One", "state": "AL"},
        {"ba_code": "AAA", "place_name": "Two", "state": "AL"},
    ]
    pops = {2024: {"0100001": 300, "0100002": 100}, 2025: {"0100001": 100, "0100002": 100}}
    pts, ws = br.build_points_and_weights(ba_rows, [], mapping, places, pops)
    assert [p["point_id"] for p in pts] == ["al-one", "al-two"]
    got = {(w["census_vintage"], w["point_id"]): w["weight"] for w in ws}
    assert got == {
        (2024, "al-one"): 0.75,
        (2024, "al-two"): 0.25,
        (2025, "al-one"): 0.5,
        (2025, "al-two"): 0.5,
    }
    assert {w["valid_from"] for w in ws if w["census_vintage"] == 2025} == {"2026-07-01T00:00:00Z"}


def test_build_rejects_regions_and_unmapped():
    ba_rows = [{"ba_code": "RRR", "is_region": True}, {"ba_code": "AAA", "is_region": False}]
    p = br.Place("0100001", "AL", "One", 33.0, -86.0)
    with pytest.raises(ValueError, match="region"):
        br.build_points_and_weights(
            ba_rows, [], [{"ba_code": "RRR", "place_name": "One", "state": "AL"}],
            {("AL", "One"): p}, {2024: {"0100001": 1}},
        )  # fmt: skip
    with pytest.raises(ValueError, match="without weather points"):
        br.build_points_and_weights(ba_rows, [], [], {}, {2024: {}})


def test_helpers():
    assert br.strip_lsad("Boise City city") == "Boise City"
    assert br.strip_lsad("Nashville-Davidson metropolitan government (balance)") == (
        "Nashville-Davidson"
    )
    assert br.point_id_for("St. Petersburg", "FL") == "fl-st-petersburg"
    assert br.local_midnight_utc(date(2026, 4, 1), "America/Denver") == datetime(
        2026, 4, 1, 6, tzinfo=UTC
    )


def test_nyiso_zone_builder_detects_drift():
    pal = b'"Time Stamp","Time Zone","Name","PTID","Load"\n"x","EST","WEST",61752,1\n'
    with pytest.raises(ValueError, match="differ"):
        br.build_nyiso_zones(pal, ISOLF_TO_ZONE)


# --------------------------------------------------------------------------- SCD2 in PostgreSQL

needs_pg = pytest.mark.skipif(
    not os.environ.get("GRIDWATCH_PG_DSN"), reason="GRIDWATCH_PG_DSN not set"
)
T0 = datetime(2020, 1, 1, tzinfo=UTC)
T1 = datetime(2022, 1, 1, tzinfo=UTC)
T2 = datetime(2024, 1, 1, tzinfo=UTC)


@pytest.fixture
def pg():
    from models.cloudsql import db

    conn = db.connect()
    db.apply_ddl(conn)
    cur = conn.cursor()
    yield cur
    conn.rollback()  # leave nothing behind
    db.close(conn)


def _ba(cur, name: str, as_of: datetime, forecast: bool = True) -> str:
    cur.execute(
        "SELECT ref.upsert_balancing_authority(%s, %s, %s, %s, %s, %s, %s, %s::timestamptz)",
        ("ZZTEST", name, "NY", "America/New_York", forecast, False, "test", as_of),
    )
    return cur.fetchone()[0]


def _versions(cur) -> list[tuple]:
    cur.execute(
        "SELECT ba_name, valid_from, valid_to, is_current FROM ref.balancing_authority"
        " WHERE ba_code = 'ZZTEST' ORDER BY valid_from"
    )
    return cur.fetchall()


@needs_pg
def test_scd2_upsert_twice_is_noop(pg):
    assert _ba(pg, "Test BA", T0) == "inserted"
    assert _ba(pg, "Test BA", T0) == "unchanged"
    assert _ba(pg, "Test BA", T1) == "unchanged"  # later as_of, same attributes
    assert len(_versions(pg)) == 1


@needs_pg
def test_scd2_change_closes_and_opens(pg):
    _ba(pg, "Test BA", T0)
    assert _ba(pg, "Test BA renamed", T1) == "changed"
    v = _versions(pg)
    assert [(r[0], r[3]) for r in v] == [("Test BA", False), ("Test BA renamed", True)]
    assert v[0][2] == v[1][1] == T1  # closed exactly where the new version starts
    # re-running the whole history is a no-op
    assert _ba(pg, "Test BA", T0) == "unchanged"
    assert _ba(pg, "Test BA renamed", T1) == "unchanged"
    pg.execute("SELECT count(*) FROM ref.balancing_authority WHERE ba_code='ZZTEST' AND is_current")
    assert pg.fetchone()[0] == 1


@needs_pg
def test_scd2_refuses_to_rewrite_closed_history(pg):
    _ba(pg, "Test BA", T0)
    _ba(pg, "Test BA renamed", T2)
    with pytest.raises(Exception, match="closed version"):
        _ba(pg, "Something else", T1)


@needs_pg
def test_scd2_retire_is_idempotent(pg):
    _ba(pg, "Test BA", T0)
    pg.execute("SELECT ref.retire_balancing_authority('ZZTEST', %s::timestamptz)", (T1,))
    assert pg.fetchone()[0] == "closed"
    pg.execute("SELECT ref.retire_balancing_authority('ZZTEST', %s::timestamptz)", (T1,))
    assert pg.fetchone()[0] == "unchanged"
    assert _ba(pg, "Test BA", T0) == "unchanged"  # seed re-run after retirement
    assert [r[3] for r in _versions(pg)] == [False]


@needs_pg
def test_weight_sum_is_checked_at_commit(pg):
    pg.execute("SELECT ref.upsert_weather_point('zz-a','A','NY',40.7,-74.0,'3699991')")
    pg.execute("SELECT ref.upsert_weather_point('zz-b','B','NY',42.9,-78.9,'3699992')")
    for point, w in (("zz-a", "0.6"), ("zz-b", "0.3")):
        pg.execute(
            "SELECT ref.upsert_ba_weather_weight('ZZTEST', %s, 10, %s::numeric, 2024,"
            " %s::timestamptz)",
            (point, w, T0),
        )
    with pytest.raises(Exception, match="sum to"):
        pg.execute("SET CONSTRAINTS ref.ba_weight_sum_is_one IMMEDIATE")


def test_export_format_and_path():
    from decimal import Decimal

    from models.cloudsql import export_reference as ex
    from models.cloudsql.load_reference import boolean, ts

    open_end = datetime(9999, 12, 31, tzinfo=UTC)
    data = ex.to_csv(
        ("ba_code", "valid_from", "valid_to", "is_current", "weight"),
        [("NYIS", T0, open_end, True, Decimal("0.50000000"))],
    )
    assert data == (
        b"ba_code,valid_from,valid_to,is_current,weight\n"
        b"NYIS,2020-01-01T00:00:00Z,,true,0.50000000\n"
    )
    path = ex.export_path("ba_weather_weight", data, date(2026, 11, 25))
    assert path.startswith("reference/ba_weather_weight/20261125_") and len(path) == 57
    assert ts("2000-01-01T00:00:00Z") == datetime(2000, 1, 1, tzinfo=UTC)
    assert boolean("true") and not boolean("false")
