"""Map every weather point to its nearest NOAA hourly station -> weather_station.csv.

    python -m models.reference.build_weather_stations --download  # fetch station lists, build
    python -m models.reference.build_weather_stations             # build from data/reference_raw/
    python -m models.reference.build_weather_stations --no-verify # skip the GHCNh HEAD checks

Why two NOAA products: ISD-Lite (one small fixed-width file per station-year) is the cheap
source for closed years, but NOAA froze ISD in Aug 2025 (isd-history END and the ISD-Lite files
stop then). Its successor, GHCNh (Global Historical Climatology Network hourly), carries the
same stations on and is used for 2025 onwards. So a station qualifies only if:
- it is a U.S. station in isd-history whose record covers 2015-07-01 .. ISD's end
  (BEGIN <= 20150701 and END >= 20250701), and
- it has a GHCNh id (USW000 + WBAN, else matched by ICAO in the GHCNh station list), and
- (with verification on) GHCNh actually serves its current-year file, checked by HTTP HEAD.
Among qualifying stations within 60 km, the nearest one with an ICAO code (an airport: better
maintained, METAR every hour) wins; if none has an ICAO code, the nearest one without.
"""

from __future__ import annotations

import argparse
import csv
import io
import math
import statistics
import sys
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
OUT_DIR = Path(__file__).resolve().parent
RAW_DIR = REPO / "data" / "reference_raw"
USER_AGENT = "GridWatch-course-project/1.0 (reference data build)"

ISD_HISTORY_URL = "https://www.ncei.noaa.gov/pub/data/noaa/isd-history.csv"
GHCNH_LIST_URL = (
    "https://www.ncei.noaa.gov/oa/global-historical-climatology-network/hourly/doc/"
    "ghcnh-station-list.csv"
)
GHCNH_YEAR_URL = (
    "https://www.ncei.noaa.gov/oa/global-historical-climatology-network/hourly/access/"
    "by-year/{year}/psv/GHCNh_{ghcnh_id}_{year}.psv"
)
SOURCES = {"isd_history": (ISD_HISTORY_URL, "isd-history.csv"),
           "ghcnh_list": (GHCNH_LIST_URL, "ghcnh-station-list.csv")}  # fmt: skip

NEED_BEGIN = "20150701"
NEED_END = "20250701"  # ISD stops in Aug 2025; GHCNh carries the station on from there
MAX_KM = 60.0
COLUMNS = ("point_id", "usaf", "wban", "icao", "ghcnh_id", "station_name",
           "station_lat", "station_lon", "distance_km", "begin", "end")  # fmt: skip


@dataclass(frozen=True)
class Station:
    usaf: str
    wban: str
    name: str
    icao: str
    lat: float
    lon: float
    begin: str
    end: str
    ghcnh_id: str = ""


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371.0088 * math.asin(math.sqrt(a))


def read_ghcnh_ids(text: str) -> tuple[set[str], dict[str, str]]:
    """All U.S. GHCNh ids, and ICAO -> GHCNh id."""
    ids, by_icao = set(), {}
    for row in csv.DictReader(io.StringIO(text.lstrip("﻿"))):
        gid = (row.get("GHCN_ID") or "").strip()
        if not gid.startswith("US"):
            continue
        ids.add(gid)
        icao = (row.get("ICAO") or "").strip()
        if icao:
            by_icao.setdefault(icao, gid)
    return ids, by_icao


def read_isd_history(
    text: str, ghcnh_ids: set[str], ghcnh_by_icao: dict[str, str]
) -> list[Station]:
    """U.S. stations with coordinates whose record covers NEED_BEGIN..NEED_END."""
    out = []
    for row in csv.DictReader(io.StringIO(text.lstrip("﻿"))):
        if row.get("CTRY") != "US" or not row.get("LAT") or not row.get("LON"):
            continue
        begin, end = row.get("BEGIN", ""), row.get("END", "")
        if not (begin and end and begin <= NEED_BEGIN and end >= NEED_END):
            continue
        lat, lon = float(row["LAT"]), float(row["LON"])
        if lat == 0.0 and lon == 0.0:
            continue
        wban, icao = row["WBAN"].strip(), (row.get("ICAO") or "").strip()
        gid = f"USW000{wban}" if wban != "99999" else ""
        if gid not in ghcnh_ids:
            gid = ghcnh_by_icao.get(icao, "") if icao else ""
        out.append(Station(row["USAF"].strip(), wban, row["STATION NAME"].strip(), icao,
                           lat, lon, begin, end, gid))  # fmt: skip
    return out


def select_station(
    lat: float,
    lon: float,
    stations: Iterable[Station],
    *,
    max_km: float = MAX_KM,
    is_live: Callable[[Station], bool] = lambda s: True,
) -> tuple[Station, float] | None:
    """Nearest qualifying ICAO station within max_km, else nearest qualifying one without."""
    near = sorted(
        ((haversine_km(lat, lon, s.lat, s.lon), s) for s in stations if s.ghcnh_id),
        key=lambda t: (t[0], t[1].usaf, t[1].wban),
    )
    near = [(d, s) for d, s in near if d <= max_km]
    for want_icao in (True, False):
        for d, s in near:
            if bool(s.icao) == want_icao and is_live(s):
                return s, d
    return None


def ghcnh_head_checker(year: int) -> Callable[[Station], bool]:
    cache: dict[str, bool] = {}

    def check(s: Station) -> bool:
        if s.ghcnh_id not in cache:
            url = GHCNH_YEAR_URL.format(year=year, ghcnh_id=s.ghcnh_id)
            req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": USER_AGENT})
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    cache[s.ghcnh_id] = resp.status == 200
            except urllib.error.HTTPError:
                cache[s.ghcnh_id] = False
        return cache[s.ghcnh_id]

    return check


def build_rows(
    points: list[dict], stations: list[Station], *, is_live: Callable[[Station], bool]
) -> tuple[list[dict], list[str]]:
    rows, unmapped = [], []
    for p in points:
        hit = select_station(float(p["lat"]), float(p["lon"]), stations, is_live=is_live)
        if hit is None:
            unmapped.append(p["point_id"])
            continue
        s, d = hit
        rows.append({"point_id": p["point_id"], "usaf": s.usaf, "wban": s.wban, "icao": s.icao,
                     "ghcnh_id": s.ghcnh_id, "station_name": s.name, "station_lat": s.lat,
                     "station_lon": s.lon, "distance_km": round(d, 2), "begin": s.begin,
                     "end": s.end})  # fmt: skip
    return rows, unmapped


def download(raw_dir: Path, *, force: bool = False) -> None:
    raw_dir.mkdir(parents=True, exist_ok=True)
    for url, name in SOURCES.values():
        target = raw_dir / name
        if target.exists() and not force:
            continue
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, timeout=120) as resp:
            target.write_bytes(resp.read())
        print(f"downloaded {name}", file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--raw-dir", type=Path, default=RAW_DIR)
    p.add_argument("--points", type=Path, default=OUT_DIR / "weather_point.csv")
    p.add_argument("--out", type=Path, default=OUT_DIR / "weather_station.csv")
    p.add_argument("--download", action="store_true")
    p.add_argument("--force-download", action="store_true")
    p.add_argument("--no-verify", action="store_true", help="skip GHCNh current-year HEADs")
    args = p.parse_args(argv)

    if args.download or args.force_download:
        download(args.raw_dir, force=args.force_download)
    read = lambda name: (args.raw_dir / name).read_text(encoding="utf-8", errors="replace")  # noqa: E731
    ids, by_icao = read_ghcnh_ids(read(SOURCES["ghcnh_list"][1]))
    stations = read_isd_history(read(SOURCES["isd_history"][1]), ids, by_icao)
    with open(args.points, encoding="utf-8") as f:
        points = list(csv.DictReader(f))
    live = (lambda s: True) if args.no_verify else ghcnh_head_checker(datetime.now(UTC).year)
    rows, unmapped = build_rows(points, stations, is_live=live)

    with open(args.out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    dists = sorted(r["distance_km"] for r in rows)
    median = round(statistics.median(dists), 2) if dists else None
    print(f"candidates={len(stations)} points={len(points)} mapped={len(rows)} "
          f"stations={len({(r['usaf'], r['wban']) for r in rows})} median_km={median} "
          f"max_km={dists[-1] if dists else None} unmapped={unmapped}")  # fmt: skip
    return 0


if __name__ == "__main__":
    sys.exit(main())
