"""Time helpers.

NYISO publishes in Eastern *prevailing* time (EST in winter, EDT in summer) and names
daily files by the Eastern date. Cloud Run and Cloud Shell run in UTC, so "today" must
always be computed in America/New_York, never from the machine clock's local date.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")

# NYISO files that carry a "Time Zone" column use these abbreviations.
_FIXED_OFFSETS = {"EST": timedelta(hours=-5), "EDT": timedelta(hours=-4)}


class NonexistentLocalTimeError(ValueError):
    """Local wall time that never happened (inside the spring-forward gap)."""


def utc_now() -> datetime:
    return datetime.now(UTC)


def _require_aware(dt: datetime) -> None:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"expected a timezone-aware datetime, got naive {dt!r}")


def et_date(now_utc: datetime) -> date:
    """Eastern calendar date for an instant. 20:30 ET on Nov 17 is 01:30 UTC on Nov 18."""
    _require_aware(now_utc)
    return now_utc.astimezone(ET).date()


def dates_to_poll(
    now_utc: datetime,
    *,
    days_ahead: int = 0,
    grace_after_midnight: timedelta = timedelta(hours=1),
) -> list[date]:
    """ET file dates a poller should request at `now_utc`, oldest first.

    - Always today's ET date.
    - Yesterday too, during the first `grace_after_midnight` of the ET day: real-time
      files post ~15-20 min late, so yesterday's last intervals arrive after midnight.
    - `days_ahead` future dates for day-ahead products (tomorrow's DAM is posted today).
    """
    _require_aware(now_utc)
    local = now_utc.astimezone(ET)
    today = local.date()
    since_midnight = local.replace(tzinfo=None) - datetime.combine(today, time(0))
    dates: list[date] = []
    if since_midnight < grace_after_midnight:
        dates.append(today - timedelta(days=1))
    dates.extend(today + timedelta(days=i) for i in range(days_ahead + 1))
    return dates


def is_ambiguous(naive_local: datetime) -> bool:
    """True for wall times that occur twice (the repeated hour when DST ends)."""
    first = naive_local.replace(tzinfo=ET, fold=0)
    second = naive_local.replace(tzinfo=ET, fold=1)
    return first.utcoffset() != second.utcoffset()


def is_nonexistent(naive_local: datetime) -> bool:
    """True for wall times skipped when DST starts (e.g. 02:30 on the spring-forward day)."""
    roundtrip = naive_local.replace(tzinfo=ET).astimezone(UTC).astimezone(ET)
    return roundtrip.replace(tzinfo=None) != naive_local


def local_to_utc(naive_local: datetime, *, tz_abbrev: str | None = None, fold: int = 0) -> datetime:
    """Convert an Eastern wall time to an aware UTC datetime.

    If the source gives the abbreviation (EST/EDT) we trust it: that is the only fully
    unambiguous case. Otherwise `fold` picks the occurrence of a repeated wall time
    (0 = first = EDT, 1 = second = EST), following PEP 495.
    """
    if naive_local.tzinfo is not None:
        raise ValueError("local_to_utc expects a naive wall time")
    if tz_abbrev:
        try:
            offset = _FIXED_OFFSETS[tz_abbrev.strip().upper()]
        except KeyError:
            raise ValueError(f"unknown Eastern time zone abbreviation {tz_abbrev!r}") from None
        return (naive_local - offset).replace(tzinfo=UTC)
    if is_nonexistent(naive_local):
        raise NonexistentLocalTimeError(f"{naive_local} does not exist in America/New_York")
    return naive_local.replace(tzinfo=ET, fold=fold).astimezone(UTC)


def iso_z(dt: datetime) -> str:
    """ISO-8601 UTC with a trailing Z, the format used in every landed record."""
    _require_aware(dt)
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
