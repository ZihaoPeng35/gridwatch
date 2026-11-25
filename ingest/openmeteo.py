"""Open-Meteo history: URLs, call weighting, a rate pacer and normalization.

Call weighting (https://open-meteo.com/en/pricing, FAQ "How is one API call defined?"):
a request counts as one call unless it covers more than 10 variables or more than 2 weeks
for one location; then it counts fractionally ("2 weeks with 15 variables = 1.5 calls",
"4 weeks = 3.0 calls"). We model it as max(1, days/14) * max(1, variables/10). That fits
both documented examples, but the exact formula is not published, so treat it as an estimate.
Free-tier limits (https://open-meteo.com/en/terms) are < 600/min, < 5,000/hour, < 10,000/day.
They apply per IP. 429 is not documented, but we handle it anyway.
"""

from __future__ import annotations

import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from urllib.parse import urlencode

from ingest.timeutil import iso_z


@dataclass(frozen=True)
class Kind:
    name: str
    base_url: str
    variable: str
    model: str
    first_day: date
    lag_days: int  # the newest day worth asking for is today - lag_days


KINDS: dict[str, Kind] = {
    k.name: k
    for k in (
        Kind(
            "era5",
            "https://archive-api.open-meteo.com/v1/archive",
            "temperature_2m",
            "era5",
            date(2015, 7, 1),
            6,
        ),
        Kind(
            "forecast_d1",
            "https://previous-runs-api.open-meteo.com/v1/forecast",
            "temperature_2m_previous_day1",
            "gfs_seamless",
            date(2021, 1, 1),
            2,
        ),
    )
}


def call_weight(start: date, end: date, *, variables: int = 1) -> float:
    """Weighted API calls for one single-location request covering [start, end]."""
    days = (end - start).days + 1
    return max(1.0, days / 14) * max(1.0, variables / 10)


def build_url(kind: Kind, lat: float, lon: float, start: date, end: date) -> str:
    params = {
        "latitude": f"{lat:.4f}",
        "longitude": f"{lon:.4f}",
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": kind.variable,
        "temperature_unit": "fahrenheit",
        "timezone": "UTC",
        "timeformat": "iso8601",
        "models": kind.model,
    }
    return f"{kind.base_url}?{urlencode(params)}"


class ResponseError(ValueError):
    """The response does not have the shape, units or time zone we asked for."""


def normalize(
    kind: Kind, point_id: str, body: dict, *, fetched_at: datetime
) -> tuple[list[dict], int]:
    """One record per hour. Returns (records, null_count). Fails loudly on unit/tz drift."""
    if body.get("utc_offset_seconds", 0) != 0:
        raise ResponseError(f"expected UTC, got offset {body.get('utc_offset_seconds')}")
    units = (body.get("hourly_units") or {}).get(kind.variable)
    if units != "°F":
        raise ResponseError(f"expected °F for {kind.variable}, got {units!r}")
    hourly = body.get("hourly") or {}
    times, values = hourly.get("time"), hourly.get(kind.variable)
    if times is None or values is None or len(times) != len(values):
        raise ResponseError("hourly.time and values missing or of different length")
    fetched = iso_z(fetched_at)
    records, nulls = [], 0
    for i, (t, v) in enumerate(zip(times, values, strict=True)):
        ts = datetime.fromisoformat(t)  # "YYYY-MM-DDTHH:MM", already UTC
        if v is None:
            nulls += 1
        records.append(
            {
                "source": "openmeteo",
                "dataset": kind.name,
                "point_id": point_id,
                "ts_utc": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "temp_f": None if v is None else float(v),
                "model": kind.model,
                "fetched_at_utc": fetched,
                "row_num": i,
            }
        )
    return records, nulls


class Pacer:
    """Sliding-window limiter on *weighted* calls, e.g. [(60, 500), (3600, 4500)].

    `acquire(w)` blocks until spending w more stays inside every window. A single request
    heavier than a window's limit is allowed once the window is empty (it cannot be split).
    """

    def __init__(
        self,
        windows: list[tuple[float, float]],
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.windows = windows
        self.clock, self.sleep = clock, sleep
        self.spent: deque[tuple[float, float]] = deque()
        self.horizon = max((w for w, _ in windows), default=0.0)

    def _wait_needed(self, weight: float, now: float) -> float:
        wait = 0.0
        for seconds, limit in self.windows:
            in_window = [(t, w) for t, w in self.spent if t > now - seconds]
            total = sum(w for _, w in in_window)
            if not in_window or total + weight <= limit:
                continue
            # Wait until enough old spending expires out of this window.
            excess = total + weight - limit
            freed = 0.0
            for t, w in in_window:
                freed += w
                if freed >= excess:
                    wait = max(wait, t + seconds - now)
                    break
            else:
                wait = max(wait, in_window[-1][0] + seconds - now)
        return wait

    def acquire(self, weight: float) -> float:
        slept = 0.0
        while True:
            now = self.clock()
            while self.spent and self.spent[0][0] <= now - self.horizon:
                self.spent.popleft()
            wait = self._wait_needed(weight, now)
            if wait <= 0:
                self.spent.append((now, weight))
                return slept
            self.sleep(wait + 0.01)
            slept += wait + 0.01
