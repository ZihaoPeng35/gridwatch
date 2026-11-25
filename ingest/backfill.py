"""History backfill: land NYISO monthly zips, EIA-930 bulk BALANCE files and Open-Meteo
weather history into the landing area, under the paths in docs/interfaces.md "File areas".

    python -m ingest.backfill nyiso   --start 2005-01 --end 2026-11 --sink gcs:<bucket>
    python -m ingest.backfill eia     --sink local:data/landing
    python -m ingest.backfill weather --points models/reference/weather_point.csv --dry-run

Production patterns, and why:
- Content-hash names + create-only writes: a re-run never overwrites. A file that changed
  (the current month's NYISO zip grows daily, the current EIA half-year file is revised)
  lands as a new version beside the old one. Silver dedups.
- Resumable: a small `_state/...` record per unit is written only after the unit's
  artifacts are landed. Closed units with state are skipped without any HTTP request;
  open ones use If-Modified-Since. A crash mid-unit is finished by the next run.
- Failure isolation: one unit failing does not stop the others; the exit code is non-zero
  at the end so the Cloud Run execution shows as failed.
- Cloud Run task sharding: with CLOUD_RUN_TASK_INDEX/COUNT set, task i takes every N-th
  unit (month for nyiso, half-year file for eia, point for weather). Units are disjoint,
  so tasks never write the same object.
- Politeness: NYISO/EIA are fetched sequentially with a pause between requests. Open-Meteo
  goes through a weighted-call budget and a per-minute/per-hour pacer (see openmeteo.py).
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import logging
import os
import re
import sys
import time
import zipfile
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta

import requests

from ingest import landing, nyiso, openmeteo
from ingest.httpfetch import FetchError, fetch
from ingest.nyiso_poller import make_sink
from ingest.timeutil import et_date, iso_z, utc_now

log = logging.getLogger("gridwatch.backfill")

NYISO_DATASETS = ("pal", "isolf", "damlbmp_zone", "realtime_zone", "realtime_gen")
NYISO_FIRST_MONTH = date(2005, 1, 1)
EIA_BASE_URL = "https://www.eia.gov/electricity/gridmonitor/sixMonthFiles"
EIA_FIRST = (2015, "Jul_Dec")
FAILED = ("error", "rate_limited")
# A month/half-year counts as closed (final; safe to skip forever once landed) this long
# after it ended. NYISO posts a month's zip on the 1st of the next month; EIA revises more.
NYISO_CLOSE_AFTER = timedelta(days=7)
EIA_CLOSE_AFTER = timedelta(days=60)
_POINT_ID = re.compile(r"^[A-Za-z0-9_.-]+$")

Sleep = Callable[[float], None]


@dataclass
class UnitRun:
    kind: str
    unit: str
    status: str  # landed|unchanged|already_landed|not_modified|not_published|skipped_budget|
    #              rate_limited|error
    url: str | None = None
    attempts: int = 0
    bytes: int = 0
    digest: str | None = None
    raw_written: bool = False
    members: int = 0
    members_written: int = 0
    records: int = 0
    nulls: int = 0
    weight: float = 0.0
    seconds: float = 0.0
    error: str | None = None
    notes: list[str] = field(default_factory=list)


def shard(units: Sequence, index: int, count: int) -> list:
    if count < 1 or not 0 <= index < count:
        raise ValueError(f"bad task index/count {index}/{count}")
    return list(units[index::count])


def task_from_env(env: dict | None = None) -> tuple[int, int]:
    env = os.environ if env is None else env
    return int(env.get("CLOUD_RUN_TASK_INDEX", "0")), int(env.get("CLOUD_RUN_TASK_COUNT", "1"))


def _read_state(sink: landing.Sink, key: str) -> dict:
    raw = sink.read(key)
    return json.loads(raw) if raw else {}


def _write_state(sink: landing.Sink, key: str, state: dict) -> None:
    sink.put(key, json.dumps(state, sort_keys=True, separators=(",", ":")).encode())


def _put_new(sink: landing.Sink, key: str, data: bytes) -> bool:
    # exists() first: on GCS a HEAD is much cheaper than uploading and getting a 412.
    return False if sink.exists(key) else sink.put_if_absent(key, data)


def _month(value: str) -> date:
    return datetime.strptime(value, "%Y-%m").date().replace(day=1)


def _next_month(d: date) -> date:
    return date(d.year + (d.month == 12), d.month % 12 + 1, 1)


# --------------------------------------------------------------------------- NYISO


def months(start: date, end: date) -> list[date]:
    out, m = [], start.replace(day=1)
    while m <= end:
        out.append(m)
        m = _next_month(m)
    return out


def nyiso_zip_name(ds: nyiso.Dataset, month: date) -> str:
    return f"{month:%Y%m}01{ds.suffix}_csv.zip"


def nyiso_zip_url(ds: nyiso.Dataset, month: date, *, base_url: str = nyiso.BASE_URL) -> str:
    return f"{base_url}/{ds.folder}/{nyiso_zip_name(ds, month)}"


def nyiso_raw_key(ds: nyiso.Dataset, month: date) -> str:
    return f"bronze/raw/nyiso_history/{ds.name}/{nyiso_zip_name(ds, month)}"


def nyiso_member_key(ds: nyiso.Dataset, day: date, sha16: str) -> str:
    return f"bronze/history/nyiso/{ds.name}/{day:%Y}/{day:%Y%m%d}{ds.suffix}_{sha16}.csv.gz"


def nyiso_state_key(ds: nyiso.Dataset, month: date) -> str:
    return f"_state/nyiso_history/{ds.name}/{month:%Y%m}.json"


def backfill_nyiso_month(
    ds: nyiso.Dataset,
    month: date,
    *,
    sink: landing.Sink,
    session,
    today_et: date,
    now: datetime,
) -> UnitRun:
    url = nyiso_zip_url(ds, month)
    run = UnitRun("nyiso", f"{ds.name}/{month:%Y-%m}", "error", url)
    closed = today_et >= _next_month(month) + NYISO_CLOSE_AFTER
    state_key = nyiso_state_key(ds, month)
    state = _read_state(sink, state_key)
    if closed and state.get("closed"):
        run.status, run.members = "already_landed", len(state.get("members", {}))
        return run

    try:
        res = fetch(url, session=session, if_modified_since=state.get("last_modified"))
    except FetchError as exc:
        run.error = str(exc)
        return run
    run.attempts = res.attempts
    if res.status == "not_found":
        run.status = "not_published"  # dataset not published that far back, or not yet
        return run
    if res.status == "not_modified":
        run.status = "not_modified"
        return run

    raw = res.content or b""
    run.bytes, run.digest = len(raw), landing.content_digest(raw)
    try:
        zf = zipfile.ZipFile(io.BytesIO(raw))
    except zipfile.BadZipFile:
        run.error = "response is not a zip"
        return run

    # The zip is kept as served only once the month is closed: its path carries no hash,
    # so landing a still-growing zip would freeze a partial version under the final name.
    # Open months are fully preserved by their content-hashed members.
    if closed:
        run.raw_written = _put_new(sink, nyiso_raw_key(ds, month), raw)
    else:
        run.notes.append("open month: zip itself not kept, members only")

    member_re = re.compile(rf"(\d{{8}}){re.escape(ds.suffix)}\.csv", re.IGNORECASE)
    landed: dict[str, str] = {}
    with zf:
        for info in sorted(zf.infolist(), key=lambda i: i.filename):
            if info.is_dir():
                continue
            base = info.filename.rsplit("/", 1)[-1]
            m = member_re.fullmatch(base)
            day = _parse_day(m.group(1)) if m else None
            if day is None or day.replace(day=1) != month:
                run.notes.append(f"unexpected member {info.filename!r} skipped")
                continue
            data = zf.read(info)
            sha16 = landing.content_digest(data)[:16]
            if _put_new(sink, nyiso_member_key(ds, day, sha16), landing.gzip_deterministic(data)):
                run.members_written += 1
            landed[base] = sha16
    run.members = len(landed)
    if not landed:
        run.error = "zip has no daily CSV members"
        return run

    run.status = "landed" if (run.raw_written or run.members_written) else "unchanged"
    _write_state(
        sink,
        state_key,
        {
            "closed": closed,
            "last_modified": res.last_modified,
            "zip_sha16": run.digest[:16],
            "members": landed,
            "checked_at": iso_z(now),
        },
    )
    return run


def _parse_day(yyyymmdd: str) -> date | None:
    try:
        return datetime.strptime(yyyymmdd, "%Y%m%d").date()
    except ValueError:
        return None


def run_nyiso(
    dataset_names: Sequence[str],
    month_list: Sequence[date],
    *,
    sink: landing.Sink,
    session=None,
    now: datetime | None = None,
    task: tuple[int, int] = (0, 1),
    pause: float = 1.0,
    sleep: Sleep = time.sleep,
    emit: Callable[[UnitRun], None] = lambda r: None,
) -> list[UnitRun]:
    session = session or requests.Session()
    now = now or utc_now()
    today = et_date(now)
    results = []
    for month in shard(month_list, *task):
        for name in dataset_names:
            run = _timed(
                lambda ds=nyiso.DATASETS[name], m=month: backfill_nyiso_month(
                    ds, m, sink=sink, session=session, today_et=today, now=now
                ),
                fallback=UnitRun("nyiso", f"{name}/{month:%Y-%m}", "error"),
            )
            results.append(run)
            emit(run)
            if run.attempts:
                sleep(pause)
    return results


# --------------------------------------------------------------------------- EIA


def halves(start: date, end: date) -> list[tuple[int, str]]:
    """Half-year files touching [start, end], never before 2015 Jul_Dec."""
    out = []
    for year in range(start.year, end.year + 1):
        for half, first_month in (("Jan_Jun", 1), ("Jul_Dec", 7)):
            h_start, h_end = date(year, first_month, 1), date(year, first_month + 5, 1)
            if h_end < start.replace(day=1) or h_start > end:
                continue
            if (year, first_month) < (EIA_FIRST[0], 7):
                continue
            out.append((year, half))
    return out


def _half_end(year: int, half: str) -> date:
    return date(year, 6, 30) if half == "Jan_Jun" else date(year, 12, 31)


def eia_url(year: int, half: str) -> str:
    return f"{EIA_BASE_URL}/EIA930_BALANCE_{year}_{half}.csv"


def eia_key(year: int, half: str, sha16: str) -> str:
    return f"bronze/history/eia/balance/EIA930_BALANCE_{year}_{half}_{sha16}.csv.gz"


def eia_state_key(year: int, half: str) -> str:
    return f"_state/eia_history/balance/{year}_{half}.json"


def backfill_eia_file(
    year: int, half: str, *, sink: landing.Sink, session, now: datetime
) -> UnitRun:
    url = eia_url(year, half)
    run = UnitRun("eia", f"balance/{year}_{half}", "error", url)
    closed = now.date() >= _half_end(year, half) + EIA_CLOSE_AFTER
    state_key = eia_state_key(year, half)
    state = _read_state(sink, state_key)
    if closed and state.get("closed"):
        run.status, run.digest = "already_landed", state.get("sha16")
        return run
    try:
        res = fetch(
            url,
            session=session,
            if_modified_since=state.get("last_modified"),
            timeout=(10.0, 300.0),
        )
    except FetchError as exc:
        run.error = str(exc)
        return run
    run.attempts = res.attempts
    if res.status == "not_found":
        run.status = "not_published"
        return run
    if res.status == "not_modified":
        run.status = "not_modified"
        return run
    raw = res.content or b""
    run.bytes, run.digest = len(raw), landing.content_digest(raw)
    head = raw[:300].lstrip(b"\xef\xbb\xbf").lstrip().lstrip(b'"')
    if not head.startswith(b"Balancing Authority"):
        run.error = f"unexpected header {head[:60]!r} (HTML error page?)"
        return run
    run.raw_written = _put_new(
        sink, eia_key(year, half, run.digest[:16]), landing.gzip_deterministic(raw)
    )
    run.records = raw.count(b"\n") - 1  # data lines, approximately (quoted newlines aside)
    run.status = "landed" if run.raw_written else "unchanged"
    _write_state(
        sink,
        state_key,
        {
            "closed": closed,
            "last_modified": res.last_modified,
            "sha16": run.digest[:16],
            "checked_at": iso_z(now),
        },
    )
    return run


def run_eia(
    files: Sequence[tuple[int, str]],
    *,
    sink: landing.Sink,
    session=None,
    now: datetime | None = None,
    task: tuple[int, int] = (0, 1),
    pause: float = 1.0,
    sleep: Sleep = time.sleep,
    emit: Callable[[UnitRun], None] = lambda r: None,
) -> list[UnitRun]:
    session = session or requests.Session()
    now = now or utc_now()
    results = []
    for year, half in shard(files, *task):
        run = _timed(
            lambda y=year, h=half: backfill_eia_file(y, h, sink=sink, session=session, now=now),
            fallback=UnitRun("eia", f"balance/{year}_{half}", "error"),
        )
        results.append(run)
        emit(run)
        if run.attempts:
            sleep(pause)
    return results


# --------------------------------------------------------------------------- weather


@dataclass(frozen=True)
class Point:
    point_id: str
    lat: float
    lon: float


@dataclass(frozen=True)
class Chunk:
    kind: str
    point: Point
    year: int
    start: date
    end: date

    @property
    def weight(self) -> float:
        return openmeteo.call_weight(self.start, self.end)

    @property
    def unit(self) -> str:
        return f"{self.kind}/{self.point.point_id}/{self.year}"


def read_points(text: str) -> list[Point]:
    reader = csv.DictReader(io.StringIO(text.lstrip("﻿")))
    missing = {"point_id", "lat", "lon"} - set(reader.fieldnames or ())
    if missing:
        raise ValueError(f"points file lacks columns {sorted(missing)}")
    points, seen = [], set()
    for row in reader:
        pid = row["point_id"].strip()
        if not _POINT_ID.match(pid):
            raise ValueError(f"point_id {pid!r} is not path-safe")
        if pid in seen:
            continue
        seen.add(pid)
        points.append(Point(pid, float(row["lat"]), float(row["lon"])))
    return points


def load_points(spec: str) -> list[Point]:
    if spec.startswith("gs://"):
        from google.cloud import storage  # the image ships ingest/ only; points may live in GCS

        bucket, _, name = spec[5:].partition("/")
        text = storage.Client().bucket(bucket).blob(name).download_as_text()
    else:
        with open(spec, encoding="utf-8") as f:
            text = f.read()
    return read_points(text)


def year_chunks(
    kind: openmeteo.Kind, point: Point, today: date, *, start: date | None, end: date | None
) -> list[Chunk]:
    lo = max(kind.first_day, start or kind.first_day)
    hi = min(today - timedelta(days=kind.lag_days), end or today)
    out = []
    for year in range(lo.year, hi.year + 1):
        c_start, c_end = max(lo, date(year, 1, 1)), min(hi, date(year, 12, 31))
        if c_start <= c_end:
            out.append(Chunk(kind.name, point, year, c_start, c_end))
    return out


def weather_plan(
    points: Sequence[Point],
    kinds: Sequence[str],
    today: date,
    *,
    start: date | None = None,
    end: date | None = None,
) -> list[Chunk]:
    """Q2 first: era5 + forecast_d1 for 2021+ for every point, then era5 before 2021."""
    first, later = [], []
    for p in points:
        for k in kinds:
            for c in year_chunks(openmeteo.KINDS[k], p, today, start=start, end=end):
                (first if c.year >= 2021 else later).append(c)
    return first + later


def weather_keys(c: Chunk, raw_sha: str, norm_sha: str) -> tuple[str, str]:
    stem = f"{c.point.point_id}_{c.year}"
    return (
        f"bronze/raw/weather_history/{c.kind}/{stem}_{raw_sha[:16]}.json.gz",
        f"bronze/history/weather/{c.kind}/{stem}_{norm_sha[:16]}.jsonl.gz",
    )


def weather_state_key(c: Chunk) -> str:
    return f"_state/weather_history/{c.kind}/{c.point.point_id}/{c.year}.json"


def chunk_done(sink: landing.Sink, c: Chunk) -> bool:
    state = _read_state(sink, weather_state_key(c))
    return (
        bool(state)
        and state.get("start") <= c.start.isoformat()
        and state.get("end", "") >= c.end.isoformat()
    )


class RateLimited(RuntimeError):
    pass


def backfill_weather_chunk(c: Chunk, *, sink: landing.Sink, session, now: datetime) -> UnitRun:
    kind = openmeteo.KINDS[c.kind]
    url = openmeteo.build_url(kind, c.point.lat, c.point.lon, c.start, c.end)
    run = UnitRun("weather", c.unit, "error", url, weight=round(c.weight, 3))
    try:
        # Few attempts: retrying hard into a rate limit only makes the block longer.
        res = fetch(url, session=session, max_attempts=3, base_delay=5.0, max_delay=120.0)
    except FetchError as exc:
        if "HTTP 429" in str(exc):
            raise RateLimited(str(exc)) from exc
        run.error = str(exc)
        return run
    run.attempts = res.attempts
    if res.status == "not_found":
        run.status = "not_published"
        return run
    raw = res.content or b""
    run.bytes, run.digest = len(raw), landing.content_digest(raw)
    try:
        records, run.nulls = openmeteo.normalize(
            kind, c.point.point_id, json.loads(raw), fetched_at=now
        )
    except (ValueError, openmeteo.ResponseError) as exc:
        run.error = f"bad response: {exc}"
        return run
    body = landing.to_jsonl(records)
    raw_key, norm_key = weather_keys(c, run.digest, landing.content_digest(body))
    run.raw_written = _put_new(sink, raw_key, landing.gzip_deterministic(raw))
    run.members_written = int(_put_new(sink, norm_key, landing.gzip_deterministic(body)))
    run.records = len(records)
    run.status = "landed" if (run.raw_written or run.members_written) else "unchanged"
    _write_state(
        sink,
        weather_state_key(c),
        {
            "start": c.start.isoformat(),
            "end": c.end.isoformat(),
            "raw": raw_key,
            "normalized": norm_key,
            "records": run.records,
            "nulls": run.nulls,
            "weight": run.weight,
            "fetched_at": iso_z(now),
        },
    )
    return run


def run_weather(
    plan: Sequence[Chunk],
    *,
    sink: landing.Sink,
    session=None,
    now: datetime | None = None,
    max_calls: float = 9000.0,
    pacer: openmeteo.Pacer | None = None,
    emit: Callable[[UnitRun], None] = lambda r: None,
) -> list[UnitRun]:
    """`plan` should already be this task's shard (see `weather_plan` + `shard` by point)."""
    session = session or requests.Session()
    now = now or utc_now()
    pacer = pacer or openmeteo.Pacer([(60, 500), (3600, 4500)])
    results: list[UnitRun] = []
    spent, skipped, skipped_weight, stop_reason = 0.0, 0, 0.0, None
    for c in plan:
        if chunk_done(sink, c):
            continue  # resumable: landed by an earlier run (not logged: could be thousands)
        if stop_reason or spent + c.weight > max_calls:
            stop_reason = stop_reason or "skipped_budget"
            skipped, skipped_weight = skipped + 1, skipped_weight + c.weight
            continue
        pacer.acquire(c.weight)
        spent += c.weight
        try:
            run = _timed(
                lambda c=c: backfill_weather_chunk(c, sink=sink, session=session, now=now),
                fallback=UnitRun("weather", c.unit, "error"),
                reraise=(RateLimited,),
            )
        except RateLimited as exc:
            run = UnitRun("weather", c.unit, "rate_limited", weight=c.weight, error=str(exc))
            stop_reason = "rate_limited"
        results.append(run)
        emit(run)
    if skipped:
        tail = UnitRun(
            "weather",
            f"remaining/{skipped}_chunks",
            "skipped_budget",
            records=skipped,
            weight=round(skipped_weight, 1),
            notes=[f"stopped by {stop_reason}; spent {spent:.1f} weighted calls; re-run resumes"],
        )
        results.append(tail)
        emit(tail)
    return results


# --------------------------------------------------------------------------- shared


def _timed(work: Callable[[], UnitRun], *, fallback: UnitRun, reraise: tuple = ()) -> UnitRun:
    t0 = time.monotonic()
    try:
        run = work()
    except reraise:
        raise
    except Exception as exc:  # isolate: one bad unit must not stop the rest
        log.exception("unexpected failure for %s", fallback.unit)
        run = fallback
        run.status, run.error = "error", repr(exc)
    run.seconds = round(time.monotonic() - t0, 2)
    return run


def _print(run: UnitRun) -> None:
    severity = "ERROR" if run.status in FAILED else "INFO"
    print(json.dumps({"severity": severity, "event": "backfill_unit", **asdict(run)}), flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("kind", choices=("nyiso", "eia", "weather"))
    parser.add_argument("--sink", default=os.environ.get("GRIDWATCH_SINK", "local:data/landing"))
    parser.add_argument("--start", help="nyiso/eia: YYYY-MM; weather: YYYY-MM-DD")
    parser.add_argument("--end", help="nyiso/eia: YYYY-MM; weather: YYYY-MM-DD")
    parser.add_argument("--datasets", default=",".join(NYISO_DATASETS), help="nyiso only")
    parser.add_argument("--pause", type=float, default=1.0, help="seconds between requests")
    parser.add_argument("--points", default="models/reference/weather_point.csv")
    parser.add_argument("--kinds", default="era5,forecast_d1", help="weather only")
    parser.add_argument("--max-calls", type=float, default=9000.0, help="weighted, whole job")
    parser.add_argument("--per-minute", type=float, default=500.0, help="weighted, whole job")
    parser.add_argument("--per-hour", type=float, default=4500.0, help="weighted, whole job")
    parser.add_argument("--dry-run", action="store_true", help="plan and estimate; no fetching")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")

    now = utc_now()
    task = task_from_env()
    sink = make_sink(args.sink)

    if args.kind == "nyiso":
        names = [n.strip() for n in args.datasets.split(",") if n.strip()]
        unknown = sorted(set(names) - set(nyiso.DATASETS))
        if unknown:
            parser.error(f"unknown datasets {unknown}")
        start = _month(args.start) if args.start else NYISO_FIRST_MONTH
        end = _month(args.end) if args.end else et_date(now).replace(day=1)
        month_list = months(start, end)
        if args.dry_run:
            mine = shard(month_list, *task)
            print(
                json.dumps(
                    {
                        "event": "backfill_plan",
                        "kind": "nyiso",
                        "task": task,
                        "months": len(mine),
                        "requests": len(mine) * len(names),
                    }
                )
            )
            return 0
        results = run_nyiso(
            names, month_list, sink=sink, now=now, task=task, pause=args.pause, emit=_print
        )
    elif args.kind == "eia":
        start = _month(args.start) if args.start else date(2015, 7, 1)
        end = _month(args.end) if args.end else now.date()
        files = halves(start, end)
        if args.dry_run:
            mine = shard(files, *task)
            print(json.dumps({"event": "backfill_plan", "kind": "eia", "task": task,
                              "files": [f"{y}_{h}" for y, h in mine]}))  # fmt: skip
            return 0
        results = run_eia(files, sink=sink, now=now, task=task, pause=args.pause, emit=_print)
    else:
        kinds = [k.strip() for k in args.kinds.split(",") if k.strip()]
        if set(kinds) - set(openmeteo.KINDS):
            parser.error(f"unknown kinds; known: {sorted(openmeteo.KINDS)}")
        points = shard(load_points(args.points), *task)
        w_start = date.fromisoformat(args.start) if args.start else None
        w_end = date.fromisoformat(args.end) if args.end else None
        plan = weather_plan(points, kinds, now.date(), start=w_start, end=w_end)
        # Limits are per IP; parallel tasks may share an egress IP, so split the budget.
        n = task[1]
        if args.dry_run:
            remaining = [c for c in plan if not chunk_done(sink, c)]
            q2 = sum(c.weight for c in plan if c.year >= 2021)
            print(json.dumps({
                "event": "backfill_plan", "kind": "weather", "task": task,
                "points": len(points), "chunks": len(plan),
                "weighted_calls_total": round(sum(c.weight for c in plan), 1),
                "weighted_calls_q2_2021plus": round(q2, 1),
                "remaining_chunks": len(remaining),
                "weighted_calls_remaining": round(sum(c.weight for c in remaining), 1),
                "max_calls_this_task": args.max_calls / n,
            }))  # fmt: skip
            return 0
        pacer = openmeteo.Pacer([(60, args.per_minute / n), (3600, args.per_hour / n)])
        results = run_weather(
            plan, sink=sink, now=now, max_calls=args.max_calls / n, pacer=pacer, emit=_print
        )

    failed = [r for r in results if r.status in FAILED]
    counts: dict[str, int] = {}
    for r in results:
        counts[r.status] = counts.get(r.status, 0) + 1
    print(
        json.dumps(
            {
                "severity": "ERROR" if failed else "INFO",
                "event": "backfill_summary",
                "kind": args.kind,
                "task": list(task),
                "units": len(results),
                "statuses": counts,
                "bytes": sum(r.bytes for r in results),
                "finished_at_utc": iso_z(datetime.now(UTC)),
            }
        ),
        flush=True,
    )
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
