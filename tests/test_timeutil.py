from datetime import UTC, date, datetime, timedelta

import pytest

from ingest.timeutil import (
    NonexistentLocalTimeError,
    dates_to_poll,
    et_date,
    is_ambiguous,
    is_nonexistent,
    iso_z,
    local_to_utc,
)


def test_et_date_after_8pm_eastern_is_still_today_eastern():
    # 01:30 UTC Nov 18 == 20:30 EST Nov 17. A UTC "today" would wrongly pick Nov 18.
    assert et_date(datetime(2026, 11, 18, 1, 30, tzinfo=UTC)) == date(2026, 11, 17)


def test_et_date_rejects_naive():
    with pytest.raises(ValueError):
        et_date(datetime(2026, 11, 18, 1, 30))


def test_dates_to_poll_midday_is_today_only():
    now = datetime(2026, 11, 17, 17, 0, tzinfo=UTC)  # 12:00 EST
    assert dates_to_poll(now) == [date(2026, 11, 17)]


def test_dates_to_poll_just_after_midnight_includes_yesterday():
    now = datetime(2026, 11, 18, 5, 20, tzinfo=UTC)  # 00:20 EST Nov 18
    assert dates_to_poll(now) == [date(2026, 11, 17), date(2026, 11, 18)]


def test_dates_to_poll_days_ahead_for_day_ahead_products():
    now = datetime(2026, 11, 17, 17, 0, tzinfo=UTC)
    assert dates_to_poll(now, days_ahead=1) == [date(2026, 11, 17), date(2026, 11, 18)]


def test_dates_to_poll_grace_window_is_configurable():
    now = datetime(2026, 11, 18, 5, 20, tzinfo=UTC)  # 20 min after ET midnight
    assert dates_to_poll(now, grace_after_midnight=timedelta(minutes=10)) == [date(2026, 11, 18)]


def test_dst_end_repeated_hour_is_ambiguous_and_resolved_by_fold():
    wall = datetime(2026, 11, 1, 1, 30)
    assert is_ambiguous(wall)
    assert iso_z(local_to_utc(wall, fold=0)) == "2026-11-01T05:30:00Z"  # EDT, UTC-4
    assert iso_z(local_to_utc(wall, fold=1)) == "2026-11-01T06:30:00Z"  # EST, UTC-5


def test_explicit_abbreviation_wins_over_fold():
    wall = datetime(2026, 11, 1, 1, 30)
    assert iso_z(local_to_utc(wall, tz_abbrev="EST")) == "2026-11-01T06:30:00Z"
    assert iso_z(local_to_utc(wall, tz_abbrev=" edt ")) == "2026-11-01T05:30:00Z"


def test_unknown_abbreviation_rejected():
    with pytest.raises(ValueError):
        local_to_utc(datetime(2026, 11, 1, 1, 30), tz_abbrev="CST")


def test_spring_forward_gap_does_not_exist():
    wall = datetime(2026, 3, 8, 2, 30)  # DST starts Mar 8 2026: 02:00 -> 03:00
    assert is_nonexistent(wall)
    with pytest.raises(NonexistentLocalTimeError):
        local_to_utc(wall)


def test_normal_time_is_neither_ambiguous_nor_nonexistent():
    wall = datetime(2026, 7, 4, 12, 0)
    assert not is_ambiguous(wall) and not is_nonexistent(wall)
    assert iso_z(local_to_utc(wall)) == "2026-07-04T16:00:00Z"
