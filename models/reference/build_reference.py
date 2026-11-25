"""Build the committed reference CSVs in models/reference/ from public sources.

    python -m models.reference.build_reference --download     # fetch missing sources, then build
    python -m models.reference.build_reference                # build from data/reference_raw/

Outputs (small, derived, safe to commit; the downloads stay in the gitignored data/ folder):
- balancing_authority.csv   one row per SCD2 version of each U.S. BA plus the EIA regional totals
- ba_weather_exclusions.csv non-region BAs that get no weather points, with the reason
- nyiso_zone.csv            11 NYISO load zones: PTID, pal spelling, isolf column name
- weather_point.csv         the Census places used as weather points (SCD1)
- ba_weather_weight.csv     population weights per BA and Census vintage (SCD2)

Why the SCD2 versions look the way they do (see README.md):
- A BA version starts at local midnight of its EIA "Activation Date" (or at the start of
  history, 2000-01-01T00:00:00Z, when EIA gives none) and ends at local midnight of its
  "Retirement Date". Retirement closes the version without a successor, so facts for
  WACM/WAUW stop joining on 2026-04-01 and the SWPW/BHBA versions start the same instant.
- Weights: one version per Census vintage. A vintage's estimate year is Y (July 1 of Y); Census
  publishes it the next spring, so the version becomes valid July 1 of Y + 1. The oldest vintage
  is valid from the start of history (2000-01-01) so that older facts have a bridge row to join.
"""

from __future__ import annotations

import argparse
import csv
import io
import re
import sys
import urllib.request
import zipfile
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from pathlib import Path
from zoneinfo import ZoneInfo

REPO = Path(__file__).resolve().parents[2]
OUT_DIR = Path(__file__).resolve().parent
RAW_DIR = REPO / "data" / "reference_raw"
USER_AGENT = "GridWatch-course-project/1.0 (reference data build)"

# Start of history: the first version of every key is valid from here (team rule), so facts
# from any year (NYISO since 2005, EIA-930 since 2015-07) find a dimension/bridge version.
HISTORY_START = "2000-01-01T00:00:00Z"
NYISO_ZONE_START = HISTORY_START
CENSUS_VINTAGES = (2024, 2025)  # the two latest city/town estimate vintages
WEIGHT_DECIMALS = 8
MAX_POINTS_PER_BA = 3
MAX_POINTS_TOTAL = 120
TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"  # ISO 8601, UTC

SOURCES = {
    "eia_reference": (
        "https://www.eia.gov/electricity/930-content/EIA930_Reference_Tables.xlsx",
        "EIA930_Reference_Tables.xlsx",
    ),
    "census_2024": (
        "https://www2.census.gov/programs-surveys/popest/datasets/2020-2024/cities/totals/sub-est2024.csv",
        "SUB-EST2024.csv",
    ),
    "census_2025": (
        "https://www2.census.gov/programs-surveys/popest/datasets/2020-2025/cities/totals/sub-est2025.csv",
        "SUB-EST2025.csv",
    ),
    "gazetteer": (
        "https://www2.census.gov/geo/docs/maps-data/data/gazetteer/2025_Gazetteer/2025_Gaz_place_national.zip",
        "gaz_place_2025.zip",
    ),
}
PAL_URL = "http://mis.nyiso.com/public/csv/pal/{d}pal.csv"

# EIA reporting time zones -> IANA. "Arizona" in EIA means MST all year (no DST).
EIA_TZ = {
    "Eastern": "America/New_York",
    "Central": "America/Chicago",
    "Mountain": "America/Denver",
    "Pacific": "America/Los_Angeles",
    "Arizona": "America/Phoenix",
}
# Regional totals published in the API (ingest.eia.REGIONS). Kept here as well so the build
# does not depend on the poller package; the test checks the two stay equal.
REGION_CODES = frozenset(
    {"US48", "CAL", "CAR", "CENT", "FLA", "MIDA", "MIDW",
     "NE", "NW", "NY", "SE", "SW", "TEN", "TEX"}
)  # fmt: skip
SOURCE_EIA = "EIA-930 Reference Tables"

BA_COLUMNS = (
    "ba_code", "ba_name", "region_code", "time_zone", "publishes_forecast", "is_region",
    "active_from", "retired_on", "valid_from", "valid_to", "source",
)  # fmt: skip
ZONE_COLUMNS = ("ptid", "zone_name", "isolf_name", "valid_from")
POINT_COLUMNS = ("point_id", "place_name", "state", "lat", "lon", "census_geoid")
# Gazetteer internal points that fall outside the populated city: San Francisco's place
# includes the Farallon Islands, so its internal point sits in the Pacific, 50 km offshore.
# Use the civic-center coordinates instead (where the people, and the load, are).
INTPT_OVERRIDES = {"0667000": (37.7793, -122.4193)}
WEIGHT_COLUMNS = (
    "ba_code", "point_id", "population", "weight", "census_vintage", "valid_from",
)  # fmt: skip
EXCLUSION_COLUMNS = ("ba_code", "reason")

# Census LSAD suffixes stripped to get a plain place name ("Boise City city" -> "Boise City").
_LSAD = re.compile(
    r" (city and borough|metropolitan government \(balance\)|metro government \(balance\)"
    r"|consolidated government \(balance\)|unified government \(balance\)|urban county"
    r"|city \(balance\)|city|town|village|borough|municipality)$"
)


# --------------------------------------------------------------------------- helpers


def local_midnight_utc(day: date, tz: str) -> datetime:
    """Local midnight of `day` in IANA zone `tz`, as an aware UTC datetime."""
    return datetime.combine(day, time(0), tzinfo=ZoneInfo(tz)).astimezone(UTC)


def fmt_ts(ts: datetime) -> str:
    return ts.astimezone(UTC).strftime(TS_FORMAT)


def vintage_valid_from(vintage: int, *, oldest: int) -> str:
    """July 1 of the year after the estimate year; the oldest vintage covers all history."""
    if vintage == oldest:
        return HISTORY_START
    return f"{vintage + 1}-07-01T00:00:00Z"


def slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")


def point_id_for(place_name: str, state: str) -> str:
    return f"{state.lower()}-{slug(place_name)}"


def strip_lsad(name: str) -> str:
    return _LSAD.sub("", name)


def _parse_mdy(value) -> date | None:
    if value is None or (isinstance(value, float) and value != value):  # NaN
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text or text.lower() == "nan":
        return None
    return datetime.strptime(text.split(" ")[0], "%m/%d/%Y").date()


def _yes(value) -> bool:
    return str(value).strip().lower() == "yes"


# --------------------------------------------------------------------------- balancing authorities


@dataclass(frozen=True)
class EiaBa:
    code: str
    name: str
    tz_label: str | None
    region_code: str
    generation_only: bool
    us: bool
    activation: date | None
    retirement: date | None


def read_eia_reference(path: Path) -> tuple[list[EiaBa], dict[str, tuple[str, str]]]:
    """Return (BAs, {region_code: (region_name, tz_label)}) from the EIA reference workbook."""
    import pandas as pd

    sheets = pd.read_excel(path, sheet_name=["BAs", "Regions"], dtype=object)
    bas = []
    for r in sheets["BAs"].to_dict("records"):
        code = str(r["BA Code"]).strip()
        if not code or code == "nan":
            continue
        tz = r.get("Time Zone")
        bas.append(
            EiaBa(
                code=code,
                name=str(r["BA Name"]).strip(),
                tz_label=None if tz is None or str(tz) == "nan" else str(tz).strip(),
                region_code=str(r["Region/Country Code"]).strip(),
                generation_only=_yes(r["Generation Only BA"]),
                us=_yes(r["U.S. BA"]),
                activation=_parse_mdy(r.get("Activation Date")),
                retirement=_parse_mdy(r.get("Retirement Date")),
            )
        )
    regions = {
        str(r["Region/Country Code"]).strip(): (
            str(r["Region/Country Name"]).strip(),
            None if str(r["Time Zone"]) == "nan" else str(r["Time Zone"]).strip(),
        )
        for r in sheets["Regions"].to_dict("records")
    }
    return bas, regions


def build_balancing_authority(
    bas: list[EiaBa], regions: dict[str, tuple[str, str]]
) -> tuple[list[dict], list[dict]]:
    """Return (U.S. BA + region version rows, excluded foreign BAs)."""
    rows, foreign = [], []
    for ba in bas:
        if not ba.us:
            foreign.append({"ba_code": ba.code, "reason": f"non-U.S. BA ({ba.region_code})"})
            continue
        if ba.tz_label not in EIA_TZ:
            raise ValueError(f"{ba.code}: unknown EIA time zone {ba.tz_label!r}")
        tz = EIA_TZ[ba.tz_label]
        rows.append(
            {
                "ba_code": ba.code,
                "ba_name": ba.name,
                "region_code": ba.region_code,
                "time_zone": tz,
                # EIA: generation-only BAs report neither demand nor a demand forecast.
                "publishes_forecast": not ba.generation_only,
                "is_region": False,
                "active_from": ba.activation.isoformat() if ba.activation else "",
                "retired_on": ba.retirement.isoformat() if ba.retirement else "",
                "valid_from": (
                    fmt_ts(local_midnight_utc(ba.activation, tz))
                    if ba.activation
                    else HISTORY_START
                ),
                "valid_to": fmt_ts(local_midnight_utc(ba.retirement, tz)) if ba.retirement else "",
                "source": SOURCE_EIA,
            }
        )
    missing = REGION_CODES - set(regions)
    if missing:
        raise ValueError(f"regions missing from the EIA reference tables: {sorted(missing)}")
    for code in sorted(REGION_CODES):
        name, tz_label = regions[code]
        tz = EIA_TZ[tz_label]
        rows.append(
            {
                "ba_code": code,
                "ba_name": name,
                "region_code": code,
                "time_zone": tz,
                "publishes_forecast": True,  # regional totals carry D and DF
                "is_region": True,
                "active_from": "",
                "retired_on": "",
                "valid_from": HISTORY_START,
                "valid_to": "",
                "source": SOURCE_EIA + " (Regions sheet)",
            }
        )
    codes = [r["ba_code"] for r in rows]
    if len(codes) != len(set(codes)):
        raise ValueError("duplicate BA codes (a BA code collides with a region code?)")
    rows.sort(key=lambda r: (r["is_region"], r["ba_code"], r["valid_from"]))
    return rows, foreign


def weather_exclusions(ba_rows: list[dict], bas: list[EiaBa]) -> list[dict]:
    gen_only = {b.code for b in bas if b.generation_only}
    out = []
    for r in ba_rows:
        if not r["is_region"] and r["ba_code"] in gen_only:
            out.append(
                {
                    "ba_code": r["ba_code"],
                    "reason": "generation-only BA: reports no demand or forecast, so no load "
                    "weather is needed",
                }
            )
    return out


# --------------------------------------------------------------------------- NYISO zones


def build_nyiso_zones(pal_csv: bytes, isolf_to_zone: dict[str, str]) -> list[dict]:
    """Distinct (Name, PTID) pairs of a pal daily file, joined to the isolf column names."""
    reader = csv.DictReader(io.StringIO(pal_csv.decode("utf-8-sig")))
    pairs: dict[str, int] = {}
    for row in reader:
        name, ptid = row["Name"].strip(), int(row["PTID"])
        if pairs.setdefault(name, ptid) != ptid:
            raise ValueError(f"zone {name} has two PTIDs in one pal file")
    zone_to_isolf = {z: i for i, z in isolf_to_zone.items() if z != "NYISO"}
    if set(pairs) != set(zone_to_isolf):
        raise ValueError(
            f"pal zones {sorted(pairs)} differ from ISOLF_TO_ZONE {sorted(zone_to_isolf)}"
        )
    return [
        {
            "ptid": pairs[z],
            "zone_name": z,
            "isolf_name": zone_to_isolf[z],
            "valid_from": NYISO_ZONE_START,
        }
        for z in sorted(pairs, key=lambda z: pairs[z])
    ]


# --------------------------------------------------------------------------- weather points


@dataclass(frozen=True)
class Place:
    geoid: str
    usps: str
    name: str  # plain name, LSAD stripped
    lat: float
    lon: float


def read_gazetteer(zip_path: Path) -> dict[tuple[str, str], list[Place]]:
    """{(USPS, plain name): [Place]} for every place in the Census Gazetteer."""
    with zipfile.ZipFile(zip_path) as zf:
        member = next(n for n in zf.namelist() if n.endswith(".txt"))
        text = zf.read(member).decode("utf-8-sig")
    index: dict[tuple[str, str], list[Place]] = {}
    reader = csv.DictReader(io.StringIO(text), delimiter="|")
    reader.fieldnames = [f.strip() for f in reader.fieldnames or ()]
    for r in reader:
        if r["NAME"].endswith(" CDP"):
            continue  # population estimates exist only for incorporated places
        geoid = r["GEOID"].strip()
        default = (float(r["INTPTLAT"]), float(r["INTPTLONG"].strip()))
        lat, lon = INTPT_OVERRIDES.get(geoid, default)
        p = Place(
            geoid=geoid,
            usps=r["USPS"].strip(),
            name=strip_lsad(r["NAME"].strip()),
            lat=lat,
            lon=lon,
        )
        index.setdefault((p.usps, p.name), []).append(p)
    return index


def read_census_population(path: Path, vintage: int) -> dict[str, int]:
    """{state+place GEOID: POPESTIMATE<vintage>} for incorporated places (SUMLEV 162)."""
    text = path.read_bytes().decode("latin-1")
    out = {}
    col = f"POPESTIMATE{vintage}"
    for r in csv.DictReader(io.StringIO(text)):
        if r["SUMLEV"] != "162":
            continue
        out[r["STATE"] + r["PLACE"]] = int(r[col])
    return out


def read_ba_places(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8") as f:
        return [{k: (v or "").strip() for k, v in r.items()} for r in csv.DictReader(f)]


def resolve_places(
    ba_places: list[dict], gazetteer: dict[tuple[str, str], list[Place]]
) -> dict[tuple[str, str], Place]:
    resolved, problems = {}, []
    for r in ba_places:
        key = (r["state"], r["place_name"])
        hits = gazetteer.get(key, [])
        if len(hits) != 1:
            problems.append(f"{r['ba_code']}: {key} matched {len(hits)} Census places")
            continue
        resolved[key] = hits[0]
    if problems:
        raise ValueError("unresolved places:\n  " + "\n  ".join(problems))
    return resolved


def build_points_and_weights(
    ba_rows: list[dict],
    exclusions: list[dict],
    ba_places: list[dict],
    places: dict[tuple[str, str], Place],
    populations: dict[int, dict[str, int]],
) -> tuple[list[dict], list[dict]]:
    """Return (weather_point rows, ba_weather_weight rows)."""
    region = {r["ba_code"] for r in ba_rows if r["is_region"]}
    known = {r["ba_code"] for r in ba_rows}
    excluded = {e["ba_code"] for e in exclusions}
    by_ba: dict[str, list[Place]] = {}
    for r in ba_places:
        code = r["ba_code"]
        if code not in known or code in region or code in excluded:
            raise ValueError(f"ba_places.csv maps {code}, which is unknown, a region or excluded")
        by_ba.setdefault(code, []).append(places[(r["state"], r["place_name"])])
    for code, pts in by_ba.items():
        if not 1 <= len(pts) <= MAX_POINTS_PER_BA:
            raise ValueError(f"{code} has {len(pts)} points (allowed 1-{MAX_POINTS_PER_BA})")
        if len({p.geoid for p in pts}) != len(pts):
            raise ValueError(f"{code} lists a place twice")
    unmapped = known - region - excluded - set(by_ba)
    if unmapped:
        raise ValueError(f"BAs without weather points or an exclusion: {sorted(unmapped)}")

    point_rows = {}
    for p in {p.geoid: p for pts in by_ba.values() for p in pts}.values():
        pid = point_id_for(p.name, p.usps)
        point_rows[pid] = {
            "point_id": pid,
            "place_name": p.name,
            "state": p.usps,
            "lat": round(p.lat, 6),
            "lon": round(p.lon, 6),
            "census_geoid": p.geoid,
        }
    if len(point_rows) > MAX_POINTS_TOTAL:
        raise ValueError(f"{len(point_rows)} points > {MAX_POINTS_TOTAL}")

    oldest = min(populations)
    weights = []
    for vintage in sorted(populations):
        pops = populations[vintage]
        for code in sorted(by_ba):
            pts = by_ba[code]
            missing = [p.geoid for p in pts if p.geoid not in pops]
            if missing:
                raise ValueError(f"vintage {vintage}: no population for {code} places {missing}")
            total = sum(pops[p.geoid] for p in pts)
            for p in pts:
                weights.append(
                    {
                        "ba_code": code,
                        "point_id": point_id_for(p.name, p.usps),
                        "population": pops[p.geoid],
                        "weight": round(pops[p.geoid] / total, WEIGHT_DECIMALS),
                        "census_vintage": vintage,
                        "valid_from": vintage_valid_from(vintage, oldest=oldest),
                    }
                )
    weights.sort(key=lambda w: (w["valid_from"], w["ba_code"], w["point_id"]))
    return sorted(point_rows.values(), key=lambda r: r["point_id"]), weights


# --------------------------------------------------------------------------- I/O


def write_csv(path: Path, columns: tuple[str, ...], rows: list[dict]) -> None:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=columns, lineterminator="\n")
    w.writeheader()
    for r in rows:
        w.writerow({k: _csv_value(r[k]) for k in columns})
    path.write_text(buf.getvalue(), encoding="utf-8", newline="")


def _csv_value(v):
    if isinstance(v, bool):
        return "true" if v else "false"
    return v


def _fetch(url: str) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=120) as resp:  # noqa: S310 (fixed public URLs)
        return resp.read()


def download(raw_dir: Path, *, force: bool = False) -> None:
    raw_dir.mkdir(parents=True, exist_ok=True)
    for url, name in SOURCES.values():
        target = raw_dir / name
        if target.exists() and not force:
            continue
        print(f"download {url}")
        target.write_bytes(_fetch(url))
    if not list(raw_dir.glob("pal_*.csv")):
        from datetime import timedelta

        today = datetime.now(ZoneInfo("America/New_York")).date()  # NYISO files use ET dates
        for back in range(1, 6):  # only the last ~7 days exist as daily files
            d = (today - timedelta(days=back)).strftime("%Y%m%d")
            try:
                (raw_dir / f"pal_{d}.csv").write_bytes(_fetch(PAL_URL.format(d=d)))
                print(f"download pal {d}")
                break
            except OSError as exc:
                print(f"pal {d}: {exc}")
        else:
            raise SystemExit("no NYISO pal file in the last 5 days")


def build(raw_dir: Path = RAW_DIR, out_dir: Path = OUT_DIR) -> dict[str, int]:
    from lake.contracts import ISOLF_TO_ZONE

    bas, regions = read_eia_reference(raw_dir / SOURCES["eia_reference"][1])
    ba_rows, foreign = build_balancing_authority(bas, regions)
    exclusions = weather_exclusions(ba_rows, bas)

    pal = sorted(raw_dir.glob("pal_*.csv"))
    if not pal:
        raise SystemExit(f"no pal_*.csv in {raw_dir} (run with --download)")
    zones = build_nyiso_zones(pal[-1].read_bytes(), ISOLF_TO_ZONE)

    gazetteer = read_gazetteer(raw_dir / SOURCES["gazetteer"][1])
    ba_places = read_ba_places(out_dir / "ba_places.csv")
    places = resolve_places(ba_places, gazetteer)
    populations = {
        v: read_census_population(raw_dir / SOURCES[f"census_{v}"][1], v) for v in CENSUS_VINTAGES
    }
    points, weights = build_points_and_weights(ba_rows, exclusions, ba_places, places, populations)

    write_csv(out_dir / "balancing_authority.csv", BA_COLUMNS, ba_rows)
    write_csv(out_dir / "ba_weather_exclusions.csv", EXCLUSION_COLUMNS, exclusions)
    write_csv(out_dir / "nyiso_zone.csv", ZONE_COLUMNS, zones)
    write_csv(out_dir / "weather_point.csv", POINT_COLUMNS, points)
    write_csv(out_dir / "ba_weather_weight.csv", WEIGHT_COLUMNS, weights)
    counts = {
        "balancing_authority": len(ba_rows),
        "  of which regions": sum(r["is_region"] for r in ba_rows),
        "  of which retired (closed)": sum(bool(r["valid_to"]) for r in ba_rows),
        "foreign BAs skipped": len(foreign),
        "ba_weather_exclusions": len(exclusions),
        "nyiso_zone": len(zones),
        "weather_point": len(points),
        "ba_weather_weight": len(weights),
        "  BAs with weights": len({w["ba_code"] for w in weights}),
    }
    if foreign:
        print("skipped non-U.S. BAs: " + ", ".join(f["ba_code"] for f in foreign))
    return counts


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--raw-dir", type=Path, default=RAW_DIR)
    p.add_argument("--out-dir", type=Path, default=OUT_DIR)
    p.add_argument("--download", action="store_true", help="fetch missing source files first")
    p.add_argument("--force-download", action="store_true", help="re-fetch every source file")
    a = p.parse_args(argv)
    if a.download or a.force_download:
        download(a.raw_dir, force=a.force_download)
    for k, v in build(a.raw_dir, a.out_dir).items():
        print(f"{k:32s} {v}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
