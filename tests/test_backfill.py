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
