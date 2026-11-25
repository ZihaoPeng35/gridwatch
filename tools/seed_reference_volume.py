"""Seed the Volume's reference/ area straight from models/reference/*.csv.

Interim path until Cloud SQL is up: the canonical flow is seed CSV -> Cloud SQL (SCD2 upserts)
-> export_reference -> reference/{table}/{YYYYMMDD}_{sha16}.csv. This script produces the same
file shape (same columns as the Cloud SQL tables, SCD2 valid_to/is_current derived from the
next version of each key) so the lakehouse can use time zones and weights now. A later Cloud
SQL export gets a newer date prefix and wins in pipeline.refresh_reference.

    python tools/seed_reference_volume.py [--profile a7] [--dry-run]
"""

from __future__ import annotations

import argparse
import configparser
import csv
import io
import json
import os
import subprocess
from datetime import UTC, datetime
from pathlib import Path

from ingest.databricks_files import FilesApi, VolumeSink
from ingest.landing import content_digest

ROOT = Path(__file__).resolve().parents[1]
REF = ROOT / "models" / "reference"
VOLUME = "/Volumes/workspace/gridwatch_bronze/landing"

# table -> (natural key columns, output columns in Cloud SQL order)
TABLES = {
    "balancing_authority": (
        ("ba_code",),
        ["ba_code", "ba_name", "region_code", "time_zone", "publishes_forecast", "is_region",
         "valid_from", "valid_to", "is_current", "source"],
    ),
    "nyiso_zone": (
        ("ptid",),
        ["ptid", "zone_name", "isolf_name", "valid_from", "valid_to", "is_current"],
    ),
    "weather_point": (
        None,
        ["point_id", "place_name", "state", "lat", "lon", "census_geoid"],
    ),
    "ba_weather_weight": (
        ("ba_code", "point_id"),
        ["ba_code", "point_id", "population", "weight", "census_vintage", "valid_from",
         "valid_to", "is_current"],
    ),
}  # fmt: skip


def scd2_rows(rows: list[dict], key: tuple[str, ...], group: tuple[str, ...] = ()) -> list[dict]:
    """Derive valid_to from the next version. For weights a new vintage replaces the whole set
    of a BA, so versions are ordered per BA (group) and every row of the older vintage closes
    when the BA's next vintage starts."""
    out = [dict(r) for r in rows]
    by_group: dict[tuple, list[str]] = {}
    for r in out:
        by_group.setdefault(tuple(r[g] for g in (group or key)), []).append(r["valid_from"])
    for r in out:
        starts = sorted(set(by_group[tuple(r[g] for g in (group or key))]))
        later = [s for s in starts if s > r["valid_from"]]
        if r.get("valid_to"):
            pass  # explicitly closed (e.g. retired BA)
        elif later:
            r["valid_to"] = later[0]
        else:
            r["valid_to"] = ""
        r["is_current"] = "true" if not r["valid_to"] else "false"
    return out


def build(table: str) -> bytes:
    key, cols = TABLES[table]
    with open(REF / f"{table}.csv", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    if key is not None:
        group = ("ba_code",) if table == "ba_weather_weight" else ()
        rows = scd2_rows(rows, key, group)
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=cols, extrasaction="ignore", lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return buf.getvalue().encode()


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--profile", default="a7")
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()
    today = datetime.now(UTC).strftime("%Y%m%d")
    files = {t: build(t) for t in TABLES}
    if args.dry_run:
        for t, data in files.items():
            print(t, len(data.splitlines()) - 1, "rows")
        return 0
    cfg = configparser.ConfigParser()
    cfg.read(os.path.expanduser("~/.databrickscfg"))
    out = subprocess.run(
        ["databricks", "auth", "token", "-p", args.profile],
        capture_output=True, text=True, check=True,
    )  # fmt: skip
    token = json.loads(out.stdout)["access_token"]  # used in-process only, never printed
    sink = VolumeSink(FilesApi(cfg[args.profile]["host"], token), VOLUME)
    for t, data in files.items():
        path = f"reference/{t}/{today}_{content_digest(data)[:16]}.csv"
        written = sink.put_if_absent(path, data)
        print(f"{path}: {'written' if written else 'already there'} ({len(data)} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
