from datetime import UTC, date, datetime

import pytest

from ingest.nyiso import DATASETS, HeaderDriftError, build_url, parse

FETCHED = datetime(2026, 11, 18, 1, 2, tzinfo=UTC)  # 20:02 EST Nov 17


def _parse(name, content, fetched=FETCHED):
    return parse(DATASETS[name], content, source_file=f"{name}.csv", fetched_at=fetched)


def test_build_url_uses_folder_and_suffix():
    assert (
        build_url(DATASETS["realtime_zone"], date(2026, 11, 17))
        == "http://mis.nyiso.com/public/csv/realtime/20261117realtime_zone.csv"
    )


def test_pal_dst_end_uses_time_zone_column(fixture_bytes):
    records, report = _parse("pal", fixture_bytes("pal_dst_end.csv"))
    capitl = [r for r in records if r["entity"] == "CAPITL"]
    # 01:50 EDT, 01:55 EDT, then 01:00 EST: strictly increasing in UTC, no gap or overlap.
    assert [r["ts_utc"] for r in capitl] == [
        "2026-11-01T05:50:00Z",
        "2026-11-01T05:55:00Z",
        "2026-11-01T06:00:00Z",
        "2026-11-01T06:05:00Z",
    ]
    assert capitl[0]["tz_abbrev"] == "EDT" and capitl[2]["tz_abbrev"] == "EST"
    assert report.duplicate_keys == 0
    assert report.null_values == 1  # blank Load is kept as None, not dropped
    assert capitl[3]["load_mw"] is None
    assert report.records_out == 8 and report.bad_rows == 0


def test_realtime_dst_end_resolved_by_order_and_true_duplicate_counted(fixture_bytes):
    records, report = _parse("realtime_zone", fixture_bytes("realtime_zone_dst_end.csv"))
    west = [(r["ts_utc"], r["lbmp_usd_mwh"]) for r in records if r["entity"] == "WEST"]
    assert west == [
        ("2026-11-01T05:55:00Z", 28.0),  # 01:55 first sighting -> EDT
        ("2026-11-01T07:00:00Z", 28.1),  # 02:00 EST (unambiguous)
        ("2026-11-01T06:55:00Z", 29.0),  # 01:55 second sighting -> EST
        ("2026-11-01T06:55:00Z", 29.5),  # third sighting -> real duplicate, kept + counted
    ]
    assert report.ambiguous_resolved == 2  # CAPITL and WEST each had a second sighting
    assert report.duplicate_keys == 1


def test_lookahead_rows_flagged_and_lag_basis(fixture_bytes):
    records, report = _parse("realtime_zone", fixture_bytes("realtime_zone_lookahead.csv"))
    flags = {r["ts_local"]: r["is_lookahead"] for r in records}
    assert flags == {
        "2026-11-17T19:55:00": False,
        "2026-11-17T20:00:00": False,
        "2026-11-17T20:05:00": True,
        "2026-11-17T20:15:00": True,
        "2026-11-17T22:30:00": True,
    }
    assert report.lookahead_records == 3
    assert report.max_actual_ts_utc == "2026-11-18T01:00:00Z"
    assert report.max_ts_utc == "2026-11-18T03:30:00Z"


def test_isolf_wide_is_melted_to_long(fixture_bytes):
    records, report = _parse("isolf", fixture_bytes("isolf_small.csv"))
    assert report.records_out == 6  # 2 rows x 3 zone columns
    first = {r["entity"]: r["load_forecast_mw"] for r in records if r["row_num"] == 2}
    assert first == {"Capitl": 1141.0, "N.Y.C.": 4482.0, "NYISO": 14170.0}
    assert report.null_values == 1
    assert all(r["ptid"] is None for r in records)


def test_unquoted_csv_without_seconds(fixture_bytes):
    records, _ = _parse("damlbmp_zone", fixture_bytes("damlbmp_zone_unquoted.csv"))
    assert records[0]["ts_utc"] == "2026-11-18T05:00:00Z"
    assert records[0]["ptid"] == 61757
    assert records[0]["is_lookahead"] is True  # day-ahead prices are for the future


def test_bom_is_tolerated(fixture_bytes):
    content = b"\xef\xbb\xbf" + fixture_bytes("damlbmp_zone_unquoted.csv")
    records, _ = _parse("damlbmp_zone", content)
    assert len(records) == 2


def test_missing_column_is_header_drift():
    content = b'"Time Stamp","Name","PTID","LBMP ($/MWHr)"\n"11/17/2026 00:05:00","WEST",1,2\n'
    with pytest.raises(HeaderDriftError, match="Marginal Cost Losses"):
        _parse("realtime_zone", content)


def test_extra_column_is_tolerated_and_reported(fixture_bytes):
    lines = fixture_bytes("damlbmp_zone_unquoted.csv").decode().splitlines()
    lines[0] += ",New Field"
    lines[1:] = [line + ",x" for line in lines[1:]]
    records, report = _parse("damlbmp_zone", "\n".join(lines).encode())
    assert report.extra_columns == ["New Field"]
    assert len(records) == 2


def test_empty_file_is_header_drift():
    with pytest.raises(HeaderDriftError):
        _parse("pal", b"")


def test_bad_rows_counted_not_fatal():
    content = (
        b'"Time Stamp","Time Zone","Name","PTID","Load"\n'
        b'"11/17/2026 00:00:00","EST","WEST",61752,1700.5\n'
        b'"not a time","EST","WEST",61752,1700.5\n'
        b'"11/17/2026 00:05:00","EST","WEST",61752,abc\n'
        b'"11/17/2026 00:10:00","EST","WEST"\n'
        b"\n"
    )
    records, report = _parse("pal", content)
    assert len(records) == 1
    assert report.rows_in == 4 and report.bad_rows == 3
    assert len(report.errors) == 3
