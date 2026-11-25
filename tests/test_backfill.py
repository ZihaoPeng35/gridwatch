"""History backfill: paths, idempotency, versions, sharding, weather budget and resume.

All fixtures are synthetic and built in the test; no real NYISO/EIA/Open-Meteo data.
"""

import gzip
import io
import json
import zipfile
from datetime import UTC, date, datetime
from urllib.parse import parse_qs, urlparse

import pytest

from ingest import backfill, landing, nyiso, openmeteo
from models.reference import build_weather_stations as bws

NOW = datetime(2026, 11, 25, 15, 0, tzinfo=UTC)  # 10:00 ET
PAL = nyiso.DATASETS["pal"]


class Resp:
    def __init__(self, code, content=b"", headers=None):
        self.status_code, self.content, self.headers = code, content, headers or {}


class FakeHttp:
    """Maps URL (or URL prefix) -> response, records every request."""

    def __init__(self, routes):
        self.routes, self.urls = routes, []

    def get(self, url, headers=None, timeout=None):
        self.urls.append(url)
        for key, resp in self.routes.items():
            if url.startswith(key):
                return resp(url, headers) if callable(resp) else resp
        return Resp(404)


def make_zip(members: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, data in members.items():
            zf.writestr(name, data)
    return buf.getvalue()


def pal_csv(day: str, load: str = "1000.0") -> bytes:
    return (
        '"Time Stamp","Time Zone","Name","PTID","Load"\n'
        f'"{day[4:6]}/{day[6:]}/{day[:4]} 00:00:00","EST","CAPITL",61757,{load}\n'
    ).encode()


def files(root):
    return sorted(p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file())


# --------------------------------------------------------------------------- NYISO


def test_closed_month_lands_zip_and_members_with_deterministic_gzip(tmp_path):
    members = {"20250101pal.csv": pal_csv("20250101"), "20250102pal.csv": pal_csv("20250102")}
    zbytes = make_zip(members)
    http = FakeHttp({"http://mis.nyiso.com/public/csv/pal/20250101pal_csv.zip": Resp(200, zbytes)})
    sink = landing.LocalSink(tmp_path)
    [run] = backfill.run_nyiso(
        ["pal"], [date(2025, 1, 1)], sink=sink, session=http, now=NOW, sleep=lambda s: None
    )
    assert run.status == "landed" and run.raw_written and run.members == 2
    assert run.members_written == 2
    assert (tmp_path / "bronze/raw/nyiso_history/pal/20250101pal_csv.zip").read_bytes() == zbytes
    for name, data in members.items():
        sha16 = landing.content_digest(data)[:16]
        key = f"bronze/history/nyiso/pal/2025/{name[:8]}pal_{sha16}.csv.gz"
        stored = (tmp_path / key).read_bytes()
        assert gzip.decompress(stored) == data
        assert stored == landing.gzip_deterministic(data)  # byte-identical on every run


def test_rerun_of_closed_month_makes_no_request_and_lands_nothing(tmp_path):
    zbytes = make_zip({"20250101pal.csv": pal_csv("20250101")})
    http = FakeHttp({"http://mis.nyiso.com": Resp(200, zbytes)})
    sink = landing.LocalSink(tmp_path)
    kw = dict(sink=sink, session=http, now=NOW, sleep=lambda s: None)
    backfill.run_nyiso(["pal"], [date(2025, 1, 1)], **kw)
    before = files(tmp_path)
    [run] = backfill.run_nyiso(["pal"], [date(2025, 1, 1)], **kw)
    assert run.status == "already_landed" and len(http.urls) == 1
    assert files(tmp_path) == before


def test_open_month_adds_new_and_changed_members_never_overwrites(tmp_path):
    month = date(2026, 11, 1)
    v1 = make_zip({"20261101pal.csv": pal_csv("20261101")})
    v2 = make_zip(
        {
            "20261101pal.csv": pal_csv("20261101", load="1001.5"),  # revised day
            "20261102pal.csv": pal_csv("20261102"),  # new day
        }
    )
    served = {"zip": v1}
    http = FakeHttp({"http://mis.nyiso.com": lambda u, h: Resp(200, served["zip"])})
    sink = landing.LocalSink(tmp_path)
    kw = dict(sink=sink, session=http, now=NOW, sleep=lambda s: None)

    [r1] = backfill.run_nyiso(["pal"], [month], **kw)
    assert r1.status == "landed" and not r1.raw_written  # open month: zip itself not kept
    [r_same] = backfill.run_nyiso(["pal"], [month], **kw)
    assert r_same.status == "unchanged" and len(http.urls) == 2  # open: fetched again
    served["zip"] = v2
    [r2] = backfill.run_nyiso(["pal"], [month], **kw)
    assert r2.status == "landed" and r2.members_written == 2

    day1 = sorted((tmp_path / "bronze/history/nyiso/pal/2026").glob("20261101pal_*.csv.gz"))
    assert len(day1) == 2  # old and revised versions side by side
    assert not (tmp_path / "bronze/raw/nyiso_history").exists()


def test_open_month_sends_if_modified_since_and_handles_304(tmp_path):
    zbytes = make_zip({"20261101pal.csv": pal_csv("20261101")})
    lm = "Wed, 25 Nov 2026 12:00:00 GMT"

    def serve(url, headers):
        if headers.get("If-Modified-Since") == lm:
            return Resp(304)
        return Resp(200, zbytes, {"Last-Modified": lm})

    http = FakeHttp({"http://mis.nyiso.com": serve})
    kw = dict(sink=landing.LocalSink(tmp_path), session=http, now=NOW, sleep=lambda s: None)
    backfill.run_nyiso(["pal"], [date(2026, 11, 1)], **kw)
    [run] = backfill.run_nyiso(["pal"], [date(2026, 11, 1)], **kw)
    assert run.status == "not_modified"


def test_missing_month_is_not_published_and_not_a_failure(tmp_path, capsys, monkeypatch):
    http = FakeHttp({})
    [run] = backfill.run_nyiso(
        ["isolf"], [date(2004, 1, 1)], sink=landing.LocalSink(tmp_path), session=http, now=NOW,
        sleep=lambda s: None,
    )  # fmt: skip
    assert run.status == "not_published" and run.status not in backfill.FAILED
    assert http.urls == ["http://mis.nyiso.com/public/csv/isolf/20040101isolf_csv.zip"]


def test_unexpected_members_and_bad_zip(tmp_path):
    zbytes = make_zip({"20250101pal.csv": pal_csv("20250101"), "readme.txt": b"x",
                       "20250201pal.csv": pal_csv("20250201")})  # fmt: skip
    sink = landing.LocalSink(tmp_path)
    http = FakeHttp({"http://mis.nyiso.com": Resp(200, zbytes)})
    [run] = backfill.run_nyiso(["pal"], [date(2025, 1, 1)], sink=sink, session=http, now=NOW,
                               sleep=lambda s: None)  # fmt: skip
    assert run.members == 1 and len(run.notes) == 2
    http = FakeHttp({"http://mis.nyiso.com": Resp(200, b"<html>maintenance</html>")})
    [bad] = backfill.run_nyiso(["pal"], [date(2025, 2, 1)], sink=sink, session=http, now=NOW,
                               sleep=lambda s: None)  # fmt: skip
    assert bad.status == "error" and "zip" in bad.error


def test_zip_urls_follow_the_catalog():
    month = date(2025, 1, 1)
    urls = {n: backfill.nyiso_zip_url(nyiso.DATASETS[n], month) for n in backfill.NYISO_DATASETS}
    assert urls["damlbmp_zone"].endswith("/damlbmp/20250101damlbmp_zone_csv.zip")
    assert urls["realtime_gen"].endswith("/realtime/20250101realtime_gen_csv.zip")
    assert urls["isolf"].endswith("/isolf/20250101isolf_csv.zip")


def test_task_sharding_is_disjoint_and_complete():
    units = backfill.months(date(2005, 1, 1), date(2026, 11, 1))
    parts = [backfill.shard(units, i, 4) for i in range(4)]
    flat = [u for p in parts for u in p]
    assert len(flat) == len(units) == 263 and set(flat) == set(units)
    assert backfill.task_from_env({"CLOUD_RUN_TASK_INDEX": "2", "CLOUD_RUN_TASK_COUNT": "4"}) == (
        2,
        4,
    )
    with pytest.raises(ValueError):
        backfill.shard(units, 4, 4)


# --------------------------------------------------------------------------- EIA

# The real files quote the header (and carry a BOM in some halves).
EIA_CSV = b'\xef\xbb\xbf"Balancing Authority","Data Date","Hour Number"\nNYIS,07/01/2015,1\n'


def test_eia_halves_start_at_2015_jul_dec():
    hs = backfill.halves(date(2015, 1, 1), date(2026, 11, 1))
    assert hs[0] == (2015, "Jul_Dec") and hs[-1] == (2026, "Jul_Dec") and len(hs) == 23


def test_eia_file_name_hash_and_versions(tmp_path):
    served = {"body": EIA_CSV}
    http = FakeHttp({backfill.EIA_BASE_URL: lambda u, h: Resp(200, served["body"])})
    sink = landing.LocalSink(tmp_path)
    kw = dict(sink=sink, session=http, now=NOW, sleep=lambda s: None)
    files_ = [(2015, "Jul_Dec"), (2026, "Jul_Dec")]
    r = backfill.run_eia(files_, **kw)
    assert [x.status for x in r] == ["landed", "landed"]
    sha16 = landing.content_digest(EIA_CSV)[:16]
    key = tmp_path / f"bronze/history/eia/balance/EIA930_BALANCE_2015_Jul_Dec_{sha16}.csv.gz"
    assert gzip.decompress(key.read_bytes()) == EIA_CSV

    served["body"] = EIA_CSV + b"NYIS,07/01/2015,3\n"
    r = backfill.run_eia(files_, **kw)
    assert [x.status for x in r] == ["already_landed", "landed"]  # closed half not refetched
    assert len(list((tmp_path / "bronze/history/eia/balance").glob("*2026_Jul_Dec_*"))) == 2


def test_eia_html_error_page_is_not_landed(tmp_path):
    http = FakeHttp({backfill.EIA_BASE_URL: Resp(200, b"<!DOCTYPE html><html>")})
    [r] = backfill.run_eia([(2020, "Jan_Jun")], sink=landing.LocalSink(tmp_path), session=http,
                           now=NOW, sleep=lambda s: None)  # fmt: skip
    assert r.status == "error" and not (tmp_path / "bronze").exists()


# --------------------------------------------------------------------------- weather

POINTS_CSV = "point_id,lat,lon,name\nNYC,40.71,-74.01,New York\nCHI,41.88,-87.63,Chicago\n"


def om_body(var, times, values, offset=0, unit="°F"):
    return json.dumps(
        {
            "utc_offset_seconds": offset,
            "hourly_units": {"time": "iso8601", var: unit},
            "hourly": {"time": times, var: values},
        }
    ).encode()


def om_server(url, headers):
    q = parse_qs(urlparse(url).query)
    var = q["hourly"][0]
    assert q["temperature_unit"] == ["fahrenheit"] and q["timezone"] == ["UTC"]
    day = q["start_date"][0]
    return Resp(200, om_body(var, [f"{day}T00:00", f"{day}T01:00"], [32.5, None]))


def test_points_file_and_path_safety():
    pts = backfill.read_points(POINTS_CSV)
    assert [p.point_id for p in pts] == ["NYC", "CHI"] and pts[0].lat == 40.71
    with pytest.raises(ValueError):
        backfill.read_points("point_id,lat,lon\n../x,1,2\n")
    with pytest.raises(ValueError):
        backfill.read_points("id,lat,lon\nA,1,2\n")


def test_normalize_utc_fahrenheit_nulls():
    kind = openmeteo.KINDS["forecast_d1"]
    body = json.loads(om_body(kind.variable, ["2021-03-14T06:00", "2021-03-14T07:00"], [41, None]))
    recs, nulls = openmeteo.normalize(kind, "NYC", body, fetched_at=NOW)
    assert nulls == 1
    assert recs[0] == {
        "source": "openmeteo", "dataset": "forecast_d1", "point_id": "NYC",
        "ts_utc": "2021-03-14T06:00:00Z", "temp_f": 41.0, "model": "gfs_seamless",
        "fetched_at_utc": "2026-11-25T15:00:00Z", "row_num": 0,
    }  # fmt: skip
    assert recs[1]["temp_f"] is None and recs[1]["row_num"] == 1
    with pytest.raises(openmeteo.ResponseError):
        openmeteo.normalize(kind, "NYC", json.loads(om_body(kind.variable, [], [], unit="°C")),
                            fetched_at=NOW)  # fmt: skip
    with pytest.raises(openmeteo.ResponseError):
        openmeteo.normalize(kind, "NYC", json.loads(om_body(kind.variable, [], [], offset=3600)),
                            fetched_at=NOW)  # fmt: skip


def test_call_weight_matches_documented_examples():
    d = date(2025, 1, 1)
    assert openmeteo.call_weight(d, date(2025, 1, 14)) == 1.0
    assert openmeteo.call_weight(d, date(2025, 1, 28)) == 2.0
    assert openmeteo.call_weight(d, date(2025, 1, 14), variables=15) == 1.5
    assert openmeteo.call_weight(d, date(2025, 12, 31)) == pytest.approx(365 / 14)


def test_plan_puts_q2_first_and_respects_lags():
    pts = backfill.read_points(POINTS_CSV)
    plan = backfill.weather_plan(pts, ["era5", "forecast_d1"], date(2026, 11, 25))
    years = [c.year for c in plan]
    first_old = years.index(2015)
    assert all(y >= 2021 for y in years[:first_old]) and all(y < 2021 for y in years[first_old:])
    era5 = [c for c in plan if c.kind == "era5"]
    fd1 = [c for c in plan if c.kind == "forecast_d1"]
    assert min(c.start for c in era5) == date(2015, 7, 1)
    assert max(c.end for c in era5) == date(2026, 11, 19)
    assert min(c.start for c in fd1) == date(2021, 1, 1)
    assert max(c.end for c in fd1) == date(2026, 11, 23)


def _tiny_plan():
    pts = backfill.read_points(POINTS_CSV)
    return backfill.weather_plan(
        pts, ["era5", "forecast_d1"], NOW.date(), start=date(2024, 12, 31), end=date(2025, 1, 1)
    )  # 2 points x 2 kinds x 2 years (one day each) = 8 chunks of weight 1


class NoWait(openmeteo.Pacer):
    def __init__(self):
        super().__init__([(60, 1e9)], clock=lambda: 0.0, sleep=lambda s: None)


def test_weather_lands_paths_and_resumes_from_state(tmp_path):
    sink = landing.LocalSink(tmp_path)
    http = FakeHttp({"https://": om_server})
    plan = _tiny_plan()
    assert len(plan) == 8
    runs = backfill.run_weather(plan, sink=sink, session=http, now=NOW, pacer=NoWait())
    assert [r.status for r in runs] == ["landed"] * 8 and len(http.urls) == 8
    norm = sorted((tmp_path / "bronze/history/weather/era5").glob("NYC_2025_*.jsonl.gz"))
    assert len(norm) == 1
    recs = [json.loads(x) for x in gzip.decompress(norm[0].read_bytes()).splitlines()]
    assert recs[0]["ts_utc"] == "2025-01-01T00:00:00Z" and recs[1]["temp_f"] is None
    assert list((tmp_path / "bronze/raw/weather_history/forecast_d1").glob("CHI_2024_*.json.gz"))
    assert (tmp_path / "_state/weather_history/era5/NYC/2025.json").exists()

    again = backfill.run_weather(plan, sink=sink, session=http, now=NOW, pacer=NoWait())
    assert again == [] and len(http.urls) == 8  # everything already landed: no calls


def test_weather_budget_stops_and_next_run_continues(tmp_path):
    sink = landing.LocalSink(tmp_path)
    http = FakeHttp({"https://": om_server})
    plan = _tiny_plan()
    runs = backfill.run_weather(plan, sink=sink, session=http, now=NOW, max_calls=3,
                                pacer=NoWait())  # fmt: skip
    assert [r.status for r in runs] == ["landed"] * 3 + ["skipped_budget"]
    assert runs[-1].records == 5 and len(http.urls) == 3
    runs = backfill.run_weather(plan, sink=sink, session=http, now=NOW, pacer=NoWait())
    assert [r.status for r in runs] == ["landed"] * 5 and len(http.urls) == 8


def test_weather_429_stops_the_job_as_a_failure(tmp_path):
    http = FakeHttp({"https://": Resp(429, b"", {"Retry-After": "0"})})
    runs = backfill.run_weather(_tiny_plan(), sink=landing.LocalSink(tmp_path), session=http,
                                now=NOW, pacer=NoWait())  # fmt: skip
    assert runs[0].status == "rate_limited" and runs[-1].status == "skipped_budget"
    assert len(runs) == 2 and len(http.urls) == 3  # one chunk, 3 attempts, then stop


def test_pacer_waits_for_window():
    t = {"now": 0.0}
    slept = []

    def sleep(s):
        slept.append(s)
        t["now"] += s

    p = openmeteo.Pacer([(60, 50)], clock=lambda: t["now"], sleep=sleep)
    p.acquire(26)
    t["now"] = 10
    p.acquire(20)  # 46 <= 50: no wait
    assert slept == []
    p.acquire(26)  # must wait until the first 26 expires at t=60
    assert t["now"] == pytest.approx(60.01)


# --------------------------------------------------------------------------- weather: NOAA ISD


def isd_line(y, m, d, h, temp_c10):
    rest = (-22, 10187, 320, 67, -9999, -1, -9999)
    return f"{y:4d} {m:02d} {d:02d} {h:02d}{temp_c10:6d}" + "".join(f"{v:6d}" for v in rest)


STATIONS_CSV = (
    "point_id,usaf,wban,icao,ghcnh_id,station_name,station_lat,station_lon,distance_km,begin,end\n"
    "chi-a,725340,14819,KMDW,USW00014819,MIDWAY,41.784,-87.755,8.3,19730101,20250827\n"
    "chi-b,725340,14819,KMDW,USW00014819,MIDWAY,41.784,-87.755,12.0,19730101,20250827\n"
    "nyc,725053,94728,KNYC,USW00094728,CENTRAL PARK,40.779,-73.969,13.2,20050101,20250827\n"
)
GHCNH_HEAD = (
    "STATION|Station_name|DATE|Year|Month|Day|Hour|Minute|temperature|"
    "temperature_Measurement_Code|temperature_Quality_Code|temperature_Report_Type\n"
)


def ghcnh_row(ts, temp, qc=""):
    return f"USW00014819|MIDWAY|{ts}|0|0|0|0|0|{temp}||{qc}|FM15\n"


def test_isd_lite_fixed_width_parse_missing_and_negative():
    lines = [
        isd_line(2024, 1, 1, 0, 11),
        isd_line(2024, 1, 1, 1, -9999),
        isd_line(2024, 1, 1, 2, -178),
        isd_line(2024, 1, 1, 2, 500),
    ]
    hours = backfill.parse_isd_lite("\n".join(lines) + "\n\n")
    t0 = datetime(2024, 1, 1, tzinfo=UTC)
    assert hours[t0] == pytest.approx(33.98)  # 1.1 C
    assert hours[t0.replace(hour=1)] is None  # -9999 = missing
    assert hours[t0.replace(hour=2)] == pytest.approx(-0.04)  # -17.8 C; first of a dup hour
    assert backfill.c10_to_f(0) == 32.0 and backfill.c10_to_f(-400) == -40.0
    assert backfill.c10_to_f(-9999) is None
    with pytest.raises(ValueError, match="line 1"):
        backfill.parse_isd_lite("garbage line here\n")


def test_ghcnh_reduces_to_one_value_per_hour_closest_valid_wins():
    rows = [
        ghcnh_row("2026-01-01T00:00:00", "1.7"),  # hour 00, offset 0
        ghcnh_row("2026-01-01T00:07:00", "0.6"),  # hour 00, farther
        ghcnh_row("2026-01-01T00:51:00", "0.0"),  # rounds to 01:00
        ghcnh_row("2026-01-01T01:20:00", "9.0"),  # hour 01, farther than 00:51
        ghcnh_row("2026-01-01T02:00:00", "5.0", "7"),  # failed QC: ignored
        ghcnh_row("2026-01-01T02:10:00", "-10.0", "1"),
        ghcnh_row("2026-01-01T03:00:00", ""),  # no temperature at all
        "short|line\n",
    ]
    h = backfill.parse_ghcnh(GHCNH_HEAD + "".join(rows))
    t0 = datetime(2026, 1, 1, tzinfo=UTC)
    assert h[t0] == pytest.approx(35.06)
    assert h[t0.replace(hour=1)] == 32.0
    assert h[t0.replace(hour=2)] == 14.0
    assert h[t0.replace(hour=3)] is None and len(h) == 4
    with pytest.raises(ValueError, match="header"):
        backfill.parse_ghcnh("STATION|DATE\n")


def test_isd_records_match_open_meteo_shape_and_start_2015_07():
    hours = {
        datetime(2015, 6, 30, 23, tzinfo=UTC): 70.0,
        datetime(2015, 7, 1, tzinfo=UTC): None,
        datetime(2015, 7, 1, 1, tzinfo=UTC): 71.5,
    }
    recs, nulls = backfill.isd_records(hours, "nyc", model="isd-lite", fetched_at=NOW)
    assert nulls == 1 and [r["row_num"] for r in recs] == [0, 1]
    assert recs[1] == {
        "source": "noaa_isd",
        "dataset": "isd",
        "point_id": "nyc",
        "ts_utc": "2015-07-01T01:00:00Z",
        "temp_f": 71.5,
        "model": "isd-lite",
        "fetched_at_utc": "2026-11-25T15:00:00Z",
        "row_num": 1,
    }
    body = json.loads(om_body("temperature_2m", ["2025-01-01T00:00"], [1.0]))
    om, _ = openmeteo.normalize(openmeteo.KINDS["era5"], "nyc", body, fetched_at=NOW)
    assert set(om[0]) == set(recs[0])  # same record shape as the Open-Meteo normalizer


def _station(lat, lon, icao="KXXX", gid="USW00000001", usaf="720000"):
    return bws.Station(usaf, "00001", "S", icao, lat, lon, "20000101", "20250827", gid)


def test_station_list_parsing_applies_country_coverage_and_ghcnh_id():
    ghcnh = (
        "GHCN_ID,LATITUDE,LONGITUDE,ELEVATION,STATE,NAME,GSN,HCN,WMO_ID,ICAO,ISO_CODE\n"
        "USW00014819,0,0,0,IL,X,,,,KMDW,US\n"
        "USI0000KSXS,0,0,0,AL,Y,,,,KSXS,US\n"
    )
    ids, by_icao = bws.read_ghcnh_ids(ghcnh)
    head = '"USAF","WBAN","STATION NAME","CTRY","STATE","ICAO","LAT","LON","ELEV(M)","BEGIN","END"'
    rows = [
        '"725340","14819","MIDWAY","US","IL","KMDW","+41.784","-087.755","+1","19730101","20250827"',
        '"722219","99999","SHELL","US","AL","KSXS","+31.363","-085.849","+1","20131211","20250824"',
        '"720001","99999","NEW","US","IL","KNEW","+41.8","-087.7","+1","20190101","20250827"',
        '"720002","99999","DEAD","US","IL","KDED","+41.8","-087.7","+1","19730101","20200101"',
        '"720003","99999","ABROAD","CA","","CYYZ","+41.8","-087.7","+1","19730101","20250827"',
    ]
    st = bws.read_isd_history("\n".join([head, *rows]) + "\n", ids, by_icao)
    # late BEGIN, early END and non-U.S. are dropped; WBAN 99999 is matched by ICAO
    assert [(s.usaf, s.ghcnh_id) for s in st] == [
        ("725340", "USW00014819"),
        ("722219", "USI0000KSXS"),
    ]


def test_station_selection_nearest_icao_first_and_max_distance():
    assert bws.haversine_km(0, 0, 0, 1) == pytest.approx(111.2, abs=0.1)
    near_no_icao = _station(40.0, -88.0, icao="", usaf="1")  # ~1 km
    icao = _station(40.1, -88.0, usaf="2")  # ~12 km
    farther_icao = _station(40.2, -88.0, usaf="3")
    s, d = bws.select_station(39.99, -88.0, [farther_icao, near_no_icao, icao])
    assert s.usaf == "2" and d == pytest.approx(12.2, abs=0.2)  # ICAO preferred over nearer
    s, _ = bws.select_station(39.99, -88.0, [near_no_icao, icao], is_live=lambda x: x.usaf != "2")
    assert s.usaf == "1"  # no live ICAO station within range: nearest without
    assert bws.select_station(39.99, -88.0, [_station(41.0, -88.0)]) is None  # > 60 km
    assert bws.select_station(39.99, -88.0, [_station(40.0, -88.0, gid="")]) is None
    rows, unmapped = bws.build_rows(
        [
            {"point_id": "a", "lat": "39.99", "lon": "-88"},
            {"point_id": "b", "lat": "0", "lon": "0"},
        ],
        [icao],
        is_live=lambda s: True,
    )
    assert [r["point_id"] for r in rows] == ["a"] and unmapped == ["b"]
    assert set(rows[0]) == set(bws.COLUMNS)


def test_isd_stations_group_points_shard_and_reject_unsafe_ids():
    st = backfill.read_stations(STATIONS_CSV)
    assert [(s.key, s.point_ids) for s in st] == [
        ("725340-14819", ("chi-a", "chi-b")),
        ("725053-94728", ("nyc",)),
    ]
    with pytest.raises(ValueError, match="path-safe"):
        backfill.read_stations("point_id,usaf,wban\nx,../a,1\n")
    plan = backfill.isd_plan(st, 2014, 2026)
    assert len(plan) == 2 * 12 and plan[0].year == 2015  # nothing before 2015
    shards = [backfill.shard(plan, i, 4) for i in range(4)]
    assert sorted(u.unit for sh in shards for u in sh) == sorted(u.unit for u in plan)


def test_isd_paths_and_urls():
    s = backfill.read_stations(STATIONS_CSV)[0]
    old, new = backfill.IsdUnit(s, 2024), backfill.IsdUnit(s, 2025)
    assert backfill.isd_url(old) == (
        "https://noaa-isd-pds.s3.amazonaws.com/isd-lite/data/2024/725340-14819-2024.gz"
    )
    assert backfill.isd_url(new).endswith("/by-year/2025/psv/GHCNh_USW00014819_2025.psv")
    assert backfill.isd_raw_key(old, "a" * 16) == (
        "bronze/raw/weather_isd/2024/725340-14819-2024_aaaaaaaaaaaaaaaa.gz"
    )
    assert backfill.isd_raw_key(new, "b" * 16) == (
        "bronze/raw/weather_isd/2025/GHCNh_USW00014819_2025_bbbbbbbbbbbbbbbb.psv.gz"
    )
    assert backfill.isd_norm_key("chi-a", 2024, "c" * 16) == (
        "bronze/history/weather/isd/chi-a_2024_cccccccccccccccc.jsonl.gz"
    )
    assert backfill.isd_state_key(old) == "_state/weather_isd/725340-14819/2024.json"
    assert new.product(ghcnh_from=2027) == "isd-lite"


def _isd_server(gz_2024: bytes, psv_2026: list):
    def serve(url, headers):
        if url.endswith("725340-14819-2024.gz"):
            return Resp(200, gz_2024)
        if url.endswith("GHCNh_USW00014819_2026.psv"):
            return Resp(200, psv_2026[0])
        return Resp(404)

    return serve


def test_isd_backfill_lands_shared_station_once_and_resumes_closed_years(tmp_path):
    sink = landing.LocalSink(tmp_path)
    lines = [isd_line(2024, 1, 1, 0, 11), isd_line(2024, 1, 1, 1, -9999)]
    gz = gzip.compress(("\n".join(lines) + "\n").encode())
    psv = [(GHCNH_HEAD + ghcnh_row("2026-11-20T00:00:00", "1.0")).encode()]
    http = FakeHttp({"https://": _isd_server(gz, psv)})
    chi = backfill.read_stations(STATIONS_CSV)[:1]
    plan = backfill.isd_plan(chi, 2024, 2026)  # 2024 isd-lite, 2025 missing, 2026 ghcnh (open)
    runs = backfill.run_isd(plan, sink=sink, session=http, now=NOW, sleep=lambda s: None)
    assert [r.status for r in runs] == ["landed", "not_published", "landed"]
    assert runs[0].members_written == 2 and runs[0].records == 2 and runs[0].nulls == 1
    sha = landing.content_digest(gz)[:16]
    raw = tmp_path / f"bronze/raw/weather_isd/2024/725340-14819-2024_{sha}.gz"
    assert raw.read_bytes() == gz  # landed as served
    norm = sorted((tmp_path / "bronze/history/weather/isd").glob("chi-*_2024_*.jsonl.gz"))
    assert [p.name[:5] for p in norm] == ["chi-a", "chi-b"]  # one download, one file per point
    rec = json.loads(gzip.decompress(norm[0].read_bytes()).splitlines()[0])
    assert rec["model"] == "isd-lite" and rec["temp_f"] == pytest.approx(33.98)
    ghcnh_raw = tmp_path / "bronze/raw/weather_isd/2026"
    assert len(list(ghcnh_raw.glob("GHCNh_USW00014819_2026_*.psv.gz"))) == 1

    psv[0] += ghcnh_row("2026-11-21T00:00:00", "2.0").encode()  # the current year grew
    n = len(http.urls)
    runs = backfill.run_isd(plan, sink=sink, session=http, now=NOW, sleep=lambda s: None)
    assert [r.status for r in runs] == ["already_landed", "not_published", "landed"]
    assert len(http.urls) == n + 2  # closed 2024 skipped without HTTP; 2026 re-fetched
    assert len(list(ghcnh_raw.glob("GHCNh_*.psv.gz"))) == 2  # new content, new name
    assert len(list((tmp_path / "bronze/history/weather/isd").glob("chi-a_2026_*"))) == 2

    runs = backfill.run_isd(plan, sink=sink, session=http, now=NOW, sleep=lambda s: None)
    assert runs[2].status == "unchanged"  # same content again: nothing new written


def test_isd_bad_file_is_an_error_and_lands_nothing(tmp_path):
    http = FakeHttp({"https://": Resp(200, b"<html>not gzip</html>")})
    plan = backfill.isd_plan(backfill.read_stations(STATIONS_CSV)[:1], 2024, 2024)
    sink = landing.LocalSink(tmp_path)
    [run] = backfill.run_isd(plan, sink=sink, session=http, now=NOW, sleep=lambda s: None)
    assert run.status == "error" and "bad isd-lite file" in run.error
    assert not (tmp_path / "bronze").exists() and not (tmp_path / "_state").exists()
