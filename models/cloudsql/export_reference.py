"""Export every ref table (all SCD2 versions) to the landing area for the lakehouse and Snowflake.

    python -m models.cloudsql.export_reference --sink local:data/landing
    python -m models.cloudsql.export_reference --sink gcs:<bucket>

Writes reference/{table}/{YYYYMMDD}_{sha16}.csv (UTC export date; sha16 = first 16 hex of the
SHA-256 of the CSV bytes) with create-only put_if_absent: an unchanged table re-exported on the
same day is a no-op, and a changed table gets a new file instead of overwriting one.

CSV format (shared with the lakehouse readers): header = the Cloud SQL column names exactly;
timestamps ISO 8601 UTC (YYYY-MM-DDTHH:MM:SSZ); booleans true/false; valid_to is EMPTY for open
versions (the 9999-12-31 sentinel is a database detail; Snowflake maps empty to 9999-12-31).

Alternative without Python: `gcloud sql export csv gridwatch-ref gs://<bucket>/reference/... \
  --database=gridwatch --query="SELECT ..."` (needs the instance service account to have write
access on the bucket, and writes no header row, so this script is the default).
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import sys
from datetime import UTC, date, datetime
from decimal import Decimal

from models.cloudsql import db

OPEN_END_YEAR = 9999
TABLES: dict[str, tuple[tuple[str, ...], str]] = {
    "balancing_authority": (
        ("ba_code", "valid_from", "ba_name", "region_code", "time_zone", "publishes_forecast",
         "is_region", "valid_to", "is_current", "source"),
        "ba_code, valid_from",
    ),
    "nyiso_zone": (
        ("ptid", "valid_from", "zone_name", "isolf_name", "valid_to", "is_current"),
        "ptid, valid_from",
    ),
    "price_node": (
        ("ptid", "valid_from", "node_name", "level", "valid_to", "is_current"),
        "ptid, valid_from",
    ),
    "weather_point": (
        ("point_id", "place_name", "state", "lat", "lon", "census_geoid"),
        "point_id",
    ),
    "ba_weather_weight": (
        ("ba_code", "point_id", "valid_from", "population", "weight", "census_vintage",
         "valid_to", "is_current"),
        "ba_code, point_id, valid_from",
    ),
}  # fmt: skip


def fmt(value) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        if value.year >= OPEN_END_YEAR:
            return ""  # open version
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    return str(value).strip() if isinstance(value, str) else str(value)


def to_csv(columns: tuple[str, ...], rows: list[tuple]) -> bytes:
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(columns)
    for r in rows:
        w.writerow([fmt(v) for v in r])
    return buf.getvalue().encode("utf-8")


def export_path(table: str, data: bytes, day: date) -> str:
    return f"reference/{table}/{day:%Y%m%d}_{hashlib.sha256(data).hexdigest()[:16]}.csv"


def export_all(conn, sink, day: date | None = None) -> list[tuple[str, str, int, bool]]:
    day = day or datetime.now(UTC).date()
    out = []
    cur = conn.cursor()
    for table, (columns, order) in TABLES.items():
        cur.execute(f"SELECT {', '.join(columns)} FROM ref.{table} ORDER BY {order}")  # noqa: S608
        rows = cur.fetchall()
        data = to_csv(columns, rows)
        path = export_path(table, data, day)
        written = sink.put_if_absent(path, data)
        out.append((table, path, len(rows), written))
    conn.commit()
    return out


def main(argv: list[str] | None = None) -> int:
    from ingest.nyiso_poller import make_sink

    p = argparse.ArgumentParser(description="Export ref tables to reference/{table}/ CSVs")
    p.add_argument("--sink", default="local:data/landing", help="local:<dir> or gcs:<bucket>")
    a = p.parse_args(argv)
    sink = make_sink(a.sink)
    conn = db.connect()
    try:
        for table, path, n, written in export_all(conn, sink):
            print(f"{table:22s} rows={n:<5d} {'written' if written else 'exists '} {path}")
    finally:
        db.close(conn)
    return 0


if __name__ == "__main__":
    sys.exit(main())
