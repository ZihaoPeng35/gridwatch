"""EIA API v2, route electricity/rto/region-data (hourly demand and day-ahead forecast).

- `period` is published as "YYYY-MM-DDTHH" in UTC for frequency=hourly. We keep it as
  published and also store `period_utc` as an ISO instant. Whether it marks the start or
  the end of the hour is checked against the bulk file ("UTC Time at End of Hour") before
  Silver derives hour boundaries (see docs/interfaces.md).
- Values are revised after first posting, so each run re-reads a lookback window and the
  Silver MERGE keeps the latest value per (respondent, type, period).
- The API key travels in the query string: build_url returns a display form without it.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from urllib.parse import urlencode

from ingest.timeutil import iso_z

BASE_URL = "https://api.eia.gov/v2/electricity/rto/region-data/data/"
PAGE_SIZE = 5000  # API maximum per request
DEFAULT_TYPES = ("D", "DF")  # demand, day-ahead demand forecast
# region-data respondents that are EIA regional totals, not balancing authorities. They sum
# BAs that are also in the feed, so per-BA facts must exclude them or demand double-counts.
REGIONS = frozenset(
    {"US48", "CAL", "CAR", "CENT", "FLA", "MIDA", "MIDW",
     "NE", "NW", "NY", "SE", "SW", "TEN", "TEX"}
)  # fmt: skip


class SchemaDriftError(ValueError):
    """The API response no longer has the shape we depend on."""


def window(now: datetime, lookback_hours: int) -> tuple[str, str]:
    end = now.astimezone(UTC).replace(minute=0, second=0, microsecond=0) + timedelta(hours=24)
    start = end - timedelta(hours=lookback_hours + 24)
    # +24 h at the end: DF (forecast) rows exist for hours that have not happened yet.
    return start.strftime("%Y-%m-%dT%H"), end.strftime("%Y-%m-%dT%H")


def build_url(
    *, api_key: str, start: str, end: str, offset: int, types=DEFAULT_TYPES
) -> tuple[str, str]:
    """Return (real_url, display_url). Only display_url may be logged or stored."""
    params = [
        ("frequency", "hourly"),
        ("data[0]", "value"),
        *[("facets[type][]", t) for t in types],
        ("start", start),
        ("end", end),
        ("sort[0][column]", "period"),
        ("sort[0][direction]", "asc"),
        ("sort[1][column]", "respondent"),
        ("sort[1][direction]", "asc"),
        ("sort[2][column]", "type"),
        ("sort[2][direction]", "asc"),
        ("offset", str(offset)),
        ("length", str(PAGE_SIZE)),
    ]
    query = urlencode(params)
    return f"{BASE_URL}?api_key={api_key}&{query}", f"{BASE_URL}?api_key=REDACTED&{query}"


@dataclass
class PageReport:
    total: int
    rows: int
    null_values: int = 0
    bad_rows: int = 0
    errors: list[str] = field(default_factory=list)


def _to_float(v) -> float | None:
    if v is None or (isinstance(v, str) and v.strip() == ""):
        return None
    return float(v)


def parse_page(
    content: bytes, *, fetched_at: datetime, offset: int
) -> tuple[list[dict], PageReport]:
    try:
        body = json.loads(content)
        resp = body["response"]
        data = resp["data"]
        total = int(resp["total"])
    except (ValueError, KeyError, TypeError) as exc:
        raise SchemaDriftError(f"unexpected EIA response shape: {exc!r}") from None
    report = PageReport(total=total, rows=len(data))
    fetched = iso_z(fetched_at)
    records = []
    for i, row in enumerate(data):
        try:
            period = row["period"]
            ts = datetime.strptime(period, "%Y-%m-%dT%H").replace(tzinfo=UTC)
            value = _to_float(row.get("value"))
        except (KeyError, ValueError, TypeError) as exc:
            report.bad_rows += 1
            if len(report.errors) < 5:
                report.errors.append(f"row {offset + i}: {exc!r}")
            continue
        report.null_values += value is None
        records.append(
            {
                "source": "eia",
                "dataset": "region_data",
                "entity": row.get("respondent"),
                "entity_name": row.get("respondent-name"),
                "type": row.get("type"),
                "period": period,
                "period_utc": iso_z(ts),
                "value_mwh": value,
                "value_units": row.get("value-units"),
                "is_future": ts > fetched_at,
                "row_num": offset + i,
                "fetched_at_utc": fetched,
            }
        )
    return records, report
