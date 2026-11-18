"""NYISO public CSV feeds: dataset catalog, URLs and parsing into normalized records.

Parsing rules, and why:
- Validate the header against the columns we need. Missing column -> HeaderDriftError
  (fail loudly; the raw file is still landed so nothing is lost). Extra columns are
  tolerated and reported, because NYISO occasionally appends fields.
- Every record keeps the wall time exactly as published (`ts_local`) plus a resolved
  UTC instant (`ts_utc`). Files with a "Time Zone" column (pal) are unambiguous. For
  files without it, the repeated 1 AM hour on the DST-end day is resolved by order of
  appearance per entity: first occurrence = EDT, second = EST.
- `is_lookahead` marks intervals that had not happened yet when we fetched the file
  (realtime_zone carries ~2.5 h of advisory look-ahead prices that are later revised).
  Nothing here is "final"; the Silver MERGE decides that.
- Duplicate keys inside one file are kept (with `row_num`) and counted, not dropped:
  the poller lands evidence, Silver dedups.
"""

from __future__ import annotations

import csv
import io
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Literal

from ingest.timeutil import NonexistentLocalTimeError, is_ambiguous, iso_z, local_to_utc

BASE_URL = "http://mis.nyiso.com/public/csv"

_LBMP_COLUMNS = {
    "LBMP ($/MWHr)": "lbmp_usd_mwh",
    "Marginal Cost Losses ($/MWHr)": "mcl_usd_mwh",
    "Marginal Cost Congestion ($/MWHr)": "mcc_usd_mwh",
}


@dataclass(frozen=True)
class Dataset:
    name: str
    folder: str
    suffix: str
    layout: Literal["long", "wide"]
    # long layout: value columns (raw header -> normalized field). wide: the single field.
    values: dict[str, str] | str
    has_tz_column: bool = False
    days_ahead: int = 0  # future file dates worth polling (day-ahead products)
    description: str = ""

    @property
    def required_columns(self) -> tuple[str, ...]:
        if self.layout == "wide":
            return ("Time Stamp",)
        base = ["Time Stamp", "Name", "PTID"]
        if self.has_tz_column:
            base.insert(1, "Time Zone")
        return (*base, *self.values)


DATASETS: dict[str, Dataset] = {
    d.name: d
    for d in (
        Dataset(
            "pal", "pal", "pal", "long", {"Load": "load_mw"},
            has_tz_column=True, description="5-min actual load by zone",
        ),
        Dataset(
            "realtime_zone", "realtime", "realtime_zone", "long", _LBMP_COLUMNS,
            description="5-min real-time LBMP by zone (+ look-ahead)",
        ),
        Dataset(
            "realtime_gen", "realtime", "realtime_gen", "long", _LBMP_COLUMNS,
            description="5-min real-time LBMP by generator node (~14 MB/day)",
        ),
        Dataset(
            "damlbmp_zone", "damlbmp", "damlbmp_zone", "long", _LBMP_COLUMNS,
            days_ahead=1, description="hourly day-ahead LBMP by zone",
        ),
        Dataset(
            "isolf", "isolf", "isolf", "wide", "load_forecast_mw",
            days_ahead=1, description="hourly ISO load forecast by zone, wide",
        ),
    )
}  # fmt: skip

_TS_FORMATS = ("%m/%d/%Y %H:%M:%S", "%m/%d/%Y %H:%M")


class HeaderDriftError(ValueError):
    """The file header no longer has the columns we depend on."""


def build_url(dataset: Dataset, file_date: date, *, base_url: str = BASE_URL) -> str:
    return f"{base_url}/{dataset.folder}/{file_date:%Y%m%d}{dataset.suffix}.csv"


def parse_timestamp(value: str) -> datetime:
    value = value.strip()
    for fmt in _TS_FORMATS:
        try:
            return datetime.strptime(value, fmt)
        except ValueError:
            continue
    raise ValueError(f"unrecognized NYISO timestamp {value!r}")


def _to_float(value: str) -> float | None:
    value = value.strip()
    if value == "":
        return None
    return float(value)


def _to_int(value: str) -> int | None:
    value = value.strip()
    return int(value) if value else None


@dataclass
class ParseReport:
    dataset: str
    rows_in: int = 0
    records_out: int = 0
    bad_rows: int = 0
    null_values: int = 0
    duplicate_keys: int = 0
    lookahead_records: int = 0
    ambiguous_resolved: int = 0
    extra_columns: list[str] = field(default_factory=list)
    min_ts_utc: str | None = None
    max_ts_utc: str | None = None
    max_actual_ts_utc: str | None = None  # latest interval that was not look-ahead
    errors: list[str] = field(default_factory=list)  # first few problems, for logs

    def note_error(self, msg: str, limit: int = 5) -> None:
        if len(self.errors) < limit:
            self.errors.append(msg)


def _read_header(content: bytes) -> tuple[list[str], csv.reader]:
    text = content.decode("utf-8-sig")  # tolerate a BOM
    reader = csv.reader(io.StringIO(text))
    try:
        header = [h.strip() for h in next(reader)]
    except StopIteration:
        raise HeaderDriftError("empty file (no header)") from None
    return header, reader


def _check_header(dataset: Dataset, header: list[str], report: ParseReport) -> None:
    missing = [c for c in dataset.required_columns if c not in header]
    if missing:
        raise HeaderDriftError(f"{dataset.name}: missing columns {missing}; got {header}")
    if dataset.layout == "long":
        report.extra_columns = [c for c in header if c not in dataset.required_columns]
    elif len(header) < 2:
        raise HeaderDriftError(f"{dataset.name}: wide file has no value columns; got {header}")


def parse(
    dataset: Dataset,
    content: bytes,
    *,
    source_file: str,
    fetched_at: datetime,
) -> tuple[list[dict], ParseReport]:
    """Parse one NYISO CSV into normalized long-format records."""
    report = ParseReport(dataset=dataset.name)
    header, reader = _read_header(content)
    _check_header(dataset, header, report)
    col = {name: i for i, name in enumerate(header)}
    fetched_iso = iso_z(fetched_at)

    wall_seen: Counter[tuple[str, datetime]] = Counter()  # (entity, wall time) sightings
    utc_seen: Counter[tuple[str, datetime]] = Counter()  # (entity, UTC instant) sightings
    records: list[dict] = []
    ts_values: list[str] = []
    actual_ts: list[str] = []

    def emit(row_num: int, entity: str, ptid: int | None, naive, tz_abbrev, values) -> None:
        if tz_abbrev:
            ts_utc = local_to_utc(naive, tz_abbrev=tz_abbrev)
        else:
            occurrence = wall_seen[(entity, naive)]
            wall_seen[(entity, naive)] += 1
            fold = 0
            if is_ambiguous(naive) and occurrence >= 1:
                fold = 1  # second sighting of the repeated hour = EST
                report.ambiguous_resolved += occurrence == 1
            ts_utc = local_to_utc(naive, fold=fold)
        # A duplicate is the same entity at the same *instant*, so the two DST
        # occurrences of 01:30 are not duplicates but a third one is.
        utc_seen[(entity, ts_utc)] += 1
        if utc_seen[(entity, ts_utc)] > 1:
            report.duplicate_keys += 1

        ts_iso = iso_z(ts_utc)
        lookahead = ts_utc > fetched_at
        report.lookahead_records += lookahead
        report.null_values += sum(v is None for v in values.values())
        ts_values.append(ts_iso)
        if not lookahead:
            actual_ts.append(ts_iso)
        records.append(
            {
                "source": "nyiso",
                "dataset": dataset.name,
                "entity": entity,
                "ptid": ptid,
                "ts_local": naive.isoformat(),
                "tz_abbrev": tz_abbrev,
                "ts_utc": ts_iso,
                **values,
                "is_lookahead": lookahead,
                "source_file": source_file,
                "row_num": row_num,
                "fetched_at_utc": fetched_iso,
            }
        )

    for row_num, row in enumerate(reader, start=2):  # row 1 is the header
        if not row or all(not c.strip() for c in row):
            continue
        report.rows_in += 1
        try:
            if len(row) < len(header):
                raise ValueError(f"short row ({len(row)} of {len(header)} fields)")
            naive = parse_timestamp(row[col["Time Stamp"]])
            if dataset.layout == "long":
                tz_abbrev = row[col["Time Zone"]].strip() if dataset.has_tz_column else None
                values = {out: _to_float(row[col[raw]]) for raw, out in dataset.values.items()}
                emit(
                    row_num, row[col["Name"]].strip(), _to_int(row[col["PTID"]]),
                    naive, tz_abbrev, values,
                )  # fmt: skip
            else:
                for name in header[1:]:
                    emit(
                        row_num,
                        name,
                        None,
                        naive,
                        None,
                        {dataset.values: _to_float(row[col[name]])},
                    )
        except (ValueError, NonexistentLocalTimeError) as exc:
            report.bad_rows += 1
            report.note_error(f"row {row_num}: {exc}")

    report.records_out = len(records)
    if ts_values:
        report.min_ts_utc, report.max_ts_utc = min(ts_values), max(ts_values)
    if actual_ts:
        report.max_actual_ts_utc = max(actual_ts)
    return records, report
