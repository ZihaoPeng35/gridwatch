"""History batch on Databricks: landed history files -> Bronze Delta -> Silver MERGE -> Gold.

Writes into the SAME Silver tables as the live stream (streaming/pipeline.py), through
`lake.contracts.merge_sql`, and builds Gold with the shared `lake.gold` SELECTs, so the live and
history paths cannot drift apart.

Units of work, and why:
- A *chunk* is a year of daily files (a month for realtime_gen, one half-year file for EIA).
  Every chunk is processed bronze -> silver before the next one starts, so a run killed by the
  Free Edition usage limits loses at most one chunk, and the next run resumes there.
- Idempotent Bronze: `gridwatch_ops.batch_files` is an append-only log of (file, stage). A file
  with a 'bronze' row is never re-read; a crash between the Bronze append and the log row is
  repaired by deleting that file's Bronze rows before appending them again.
- Idempotent Silver: MERGE (latest version wins, update only on change) makes a re-run a no-op.
  Fast path: when the target has no rows at all in the chunk's time range (and, for the
  partitioned price table, in its months) and the months are older than the live window, a
  plain INSERT of the deduped rows replaces the MERGE (same result, no join with the target).
- Row order: gzip files are not splittable, so one file is read by one task and
  `monotonically_increasing_id()` increases in file order inside it. That order is `row_num`
  (dedupe tie-break) and decides the DST fall-back rule.

Time conventions (docs/interfaces.md): NYISO stamps are Eastern wall time. pal carries EST/EDT.
For the other files a wall time is resolved with both candidate offsets: if only one maps back
to the same wall time it is used; if both do (the repeated 1 AM hour) the first occurrence in
file order per (file, entity, wall time) is EDT (UTC-4) and later ones are EST (UTC-5); if
neither does (inside the spring-forward gap) the row is invalid and dropped (counted).

ANSI mode is on in serverless SQL, so every parse of published text uses try_cast /
try_to_timestamp: one bad cell becomes a null (counted in EDA), not a failed job.
"""

from __future__ import annotations

import json
import os
import re
import time
from dataclasses import dataclass
from datetime import UTC, date, datetime

from ingest.eia import REGIONS
from lake import contracts as c
from lake import gold

NY_TZ = "America/New_York"
META_COLS = (
    "_file STRING, _file_mtime TIMESTAMP, _row BIGINT, _chunk STRING, _ingested_utc TIMESTAMP"
)
LIVE_WINDOW_MONTHS = 2  # months this close to now may also be written by the live stream

_LBMP_CSV = (
    ("Time Stamp", "ts_local", "STRING"),
    ("Name", "name", "STRING"),
    ("PTID", "ptid", "INT"),
    ("LBMP ($/MWHr)", "lbmp_usd_mwh", "DOUBLE"),
    ("Marginal Cost Losses ($/MWHr)", "mcl_usd_mwh", "DOUBLE"),
    ("Marginal Cost Congestion ($/MWHr)", "mcc_usd_mwh", "DOUBLE"),
)
_PAL_CSV = (
    ("Time Stamp", "ts_local", "STRING"),
    ("Time Zone", "tz_abbrev", "STRING"),
    ("Name", "name", "STRING"),
    ("PTID", "ptid", "INT"),
    ("Load", "load_mw", "DOUBLE"),
)
ISOLF_COLUMNS = {  # isolf header -> bronze column
    "Capitl": "capitl",
    "Centrl": "centrl",
    "Dunwod": "dunwod",
    "Genese": "genese",
    "Hud Vl": "hud_vl",
    "Longil": "longil",
    "Mhk Vl": "mhk_vl",
    "Millwd": "millwd",
    "N.Y.C.": "nyc",
    "North": "north",
    "West": "west",
    "NYISO": "nyiso",
}
_ISOLF_CSV = (("Time Stamp", "ts_local", "STRING"),) + tuple(
    (h, col, "DOUBLE") for h, col in ISOLF_COLUMNS.items()
)
# EIA bulk BALANCE: header name -> bronze column. Kept as text (Bronze = as served); the
# files changed width over the years (19 columns in 2015, 65 now), so they are read per file
# by header name, not by position.
EIA_COLUMNS = {
    "Balancing Authority": "ba",
    "Data Date": "data_date",
    "Hour Number": "hour_number",
    "Local Time at End of Hour": "local_time_end",
    "UTC Time at End of Hour": "utc_time_end",
    "Demand Forecast (MW)": "demand_forecast",
    "Demand (MW)": "demand",
    "Net Generation (MW)": "net_generation",
    "Demand (MW) (Imputed)": "demand_imputed",
    "Net Generation (MW) (Imputed)": "net_generation_imputed",
    "Demand (MW) (Adjusted)": "demand_adjusted",
    "Region": "region",
}
EIA_REQUIRED = ("Balancing Authority", "UTC Time at End of Hour", "Demand (MW)")
WEATHER_SCHEMA = (
    "source STRING, dataset STRING, point_id STRING, ts_utc STRING, temp_f DOUBLE, "
    "model STRING, fetched_at_utc STRING, row_num BIGINT"
)

BATCH_FILES_DDL = (
    "source STRING, chunk STRING, file_path STRING, file_mtime TIMESTAMP, stage STRING, "
    "rows BIGINT, run_id STRING, processed_utc TIMESTAMP"
)
BATCH_CHUNKS_DDL = (
    "source STRING, chunk STRING, run_id STRING, processed_utc TIMESTAMP, files INT, "
    "bronze_rows BIGINT, unparsed_ts BIGINT, dst_gap_dropped BIGINT, dst_ambiguous BIGINT, "
    "silver_rows BIGINT, distinct_keys BIGINT, duplicate_rows BIGINT, write_mode STRING, "
    "rows_inserted BIGINT, rows_updated BIGINT, min_event_utc TIMESTAMP, "
    "max_event_utc TIMESTAMP, seconds DOUBLE"
)


@dataclass(frozen=True)
class HistorySource:
    name: str
    path: str  # relative to the Volume root
    kind: str  # nyiso_csv | eia_csv | json
    bronze: str  # bronze table name (gridwatch_bronze)
    silver: str  # lake.contracts.SILVER key
    suffix: str  # file name suffix filter
    chunking: str  # year | month | file
    csv_columns: tuple[tuple[str, str, str], ...] = ()
    entity: str = "name"  # column naming the entity inside a file (DST occurrence rule)
    level: str = ""  # nyiso_lbmp_5min level

    @property
    def bronze_columns(self) -> str:
        if self.kind == "nyiso_csv":
            return ", ".join(f"{col} {typ}" for _, col, typ in self.csv_columns)
        if self.kind == "eia_csv":
            return ", ".join(f"{col} STRING" for col in EIA_COLUMNS.values())
        return WEATHER_SCHEMA


def _nyiso(name, dataset, silver, cols, chunking="year", entity="name", level=""):
    return HistorySource(
        name, f"bronze/history/nyiso/{dataset}", "nyiso_csv", f"nyiso_history_{dataset}",
        silver, ".csv.gz", chunking, cols, entity, level,
    )  # fmt: skip


SOURCES: dict[str, HistorySource] = {
    s.name: s
    for s in (
        _nyiso("nyiso_pal", "pal", "nyiso_load_5min", _PAL_CSV),
        _nyiso("nyiso_isolf", "isolf", "nyiso_load_forecast_hour", _ISOLF_CSV, entity=""),
        _nyiso("nyiso_damlbmp_zone", "damlbmp_zone", "nyiso_dam_lbmp_hour", _LBMP_CSV),
        _nyiso("nyiso_realtime_zone", "realtime_zone", "nyiso_lbmp_5min", _LBMP_CSV,
               level="zone"),
        _nyiso("nyiso_realtime_gen", "realtime_gen", "nyiso_lbmp_5min", _LBMP_CSV,
               chunking="month", level="gen"),
        HistorySource("eia_balance", "bronze/history/eia/balance", "eia_csv",
                      "eia_history_balance", "eia_ba_hour", ".csv.gz", "file"),
        HistorySource("weather", "bronze/history/weather", "json", "weather_history",
                      "weather_hour", ".jsonl.gz", "year"),
    )
}  # fmt: skip


# --------------------------------------------------------------------------- file plan

_NYISO_FILE = re.compile(r"^(\d{4})(\d{2})(\d{2})[a-z_]+_[0-9a-f]{16}\.csv\.gz$")
_EIA_FILE = re.compile(r"^EIA930_BALANCE_(\d{4})_(Jan_Jun|Jul_Dec)_[0-9a-f]{16}\.csv\.gz$")
_WEATHER_FILE = re.compile(r"_(\d{4})_[0-9a-f]{16}\.jsonl\.gz$")


@dataclass(frozen=True)
class FileRef:
    path: str
    chunk: str
    first_month: str  # YYYY-MM range of months the file covers (for --from/--to)
    last_month: str


def file_ref(src: HistorySource, path: str) -> FileRef | None:
    """Chunk and month span from a landed file name; None for names we do not recognize."""
    base = path.rsplit("/", 1)[-1]
    if src.kind == "nyiso_csv":
        m = _NYISO_FILE.match(base)
        if not m:
            return None
        month = f"{m.group(1)}-{m.group(2)}"
        chunk = month if src.chunking == "month" else m.group(1)
        return FileRef(path, chunk, month, month)
    if src.kind == "eia_csv":
        m = _EIA_FILE.match(base)
        if not m:
            return None
        year, half = m.group(1), m.group(2)
        lo, hi = ("01", "06") if half == "Jan_Jun" else ("07", "12")
        return FileRef(path, f"{year}_{half}", f"{year}-{lo}", f"{year}-{hi}")
    m = _WEATHER_FILE.search(base)
    if not m:
        return None
    return FileRef(path, m.group(1), f"{m.group(1)}-01", f"{m.group(1)}-12")


def in_range(ref: FileRef, start: str | None, end: str | None) -> bool:
    return (not start or ref.last_month >= start) and (not end or ref.first_month <= end)


def plan_chunks(src: HistorySource, paths, start=None, end=None) -> dict[str, list[str]]:
    """{chunk: sorted file paths}, chunks in time order."""
    out: dict[str, list[str]] = {}
    for p in paths:
        ref = file_ref(src, p)
        if ref and in_range(ref, start, end):
            out.setdefault(ref.chunk, []).append(p)
    return {k: sorted(v) for k, v in sorted(out.items())}


def list_files(root: str, suffix: str) -> list[str]:
    """All files under a Volume directory (Volumes are mounted as a file system)."""
    found = []
    for dirpath, _dirs, files in os.walk(root):
        found += [f"{dirpath}/{f}" for f in files if f.endswith(suffix)]
    return sorted(found)


class HeaderDriftError(ValueError):
    """A landed file's header no longer has the columns we read by position."""


def _norm(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", name.lower())


def header_matches(header: list[str], expected: list[str]) -> bool:
    """Same column count and every name equal, or a truncation, of the expected one."""
    if len(header) != len(expected):
        return False
    for got, want in zip(header, expected, strict=True):
        g, w = _norm(got.replace("\ufeff", "")), _norm(want)
        if not g or not (w.startswith(g) or g.startswith(w)):
            return False
    return True


def read_header(path: str) -> list[str]:
    import csv
    import gzip

    with gzip.open(path, "rt", encoding="utf-8-sig", newline="") as fh:
        return next(csv.reader([fh.readline()]), [])


def check_headers(paths: list[str], expected: list[str], workers: int = 16) -> None:
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(workers) as pool:
        headers = list(pool.map(read_header, paths))
    bad = [(p, h) for p, h in zip(paths, headers, strict=True) if not header_matches(h, expected)]
    if bad:
        sample = "; ".join(f"{p.rsplit('/', 1)[-1]}: {h}" for p, h in bad[:3])
        raise HeaderDriftError(f"{len(bad)} file(s) with unexpected header: {sample}")


# --------------------------------------------------------------------------- SQL builders


def _q(values) -> str:
    return ", ".join("'" + str(v).replace("'", "''") + "'" for v in values)


def _ts(value) -> str:
    return f"TIMESTAMP '{value:%Y-%m-%d %H:%M:%S}'"


def _publisher_name() -> str:
    """Publisher file name ("20261101pal.csv") from the landed name (…_{sha16}.csv.gz)."""
    return "concat(regexp_extract(_file, '([0-9]{8}[a-z_]+)_[0-9a-f]{16}[.]csv[.]gz$', 1), '.csv')"


def _basename() -> str:
    return "element_at(split(_file, '/'), -1)"


def nyiso_resolved_sql(src: HistorySource, view: str = "hist_src") -> str:
    """Bronze NYISO rows + `wall` (parsed wall time), DST flags and `ts_utc`.

    Columns added: wall, dst_ambiguous, ts_utc (null = unparseable or in the DST gap).
    """
    has_tz = any(col == "tz_abbrev" for _, col, _ in src.csv_columns)
    wall = (
        "coalesce(try_to_timestamp(ts_local, 'MM/dd/yyyy HH:mm:ss'), "
        "try_to_timestamp(ts_local, 'MM/dd/yyyy HH:mm'), "
        # 20241101realtime_gen is published as "11/1/2024 0:05" (no zero padding)
        "try_to_timestamp(ts_local, 'M/d/yyyy H:mm:ss'), "
        "try_to_timestamp(ts_local, 'M/d/yyyy H:mm'))"
    )
    edt = f"(from_utc_timestamp(wall + INTERVAL 4 HOURS, '{NY_TZ}') = wall)"
    est = f"(from_utc_timestamp(wall + INTERVAL 5 HOURS, '{NY_TZ}') = wall)"
    tz = "nullif(upper(trim(tz_abbrev)), '')" if has_tz else "CAST(NULL AS STRING)"
    part = ", ".join(x for x in ("_file", src.entity, "wall") if x)
    return f"""WITH parsed AS (
  SELECT *, {wall} AS wall, {tz} AS _tz FROM {view}
),
flagged AS (
  SELECT *, wall IS NOT NULL AND _tz IS NULL AND {edt} AND {est} AS dst_ambiguous,
         coalesce({edt}, false) AS _edt_ok, coalesce({est}, false) AS _est_ok
  FROM parsed
),
ranked AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY {part} ORDER BY _row) AS _occ
  FROM flagged WHERE dst_ambiguous
  UNION ALL
  SELECT *, 1 AS _occ FROM flagged WHERE NOT dst_ambiguous
)
SELECT *,
  CASE WHEN wall IS NULL THEN NULL
       WHEN _tz = 'EST' THEN wall + INTERVAL 5 HOURS
       WHEN _tz = 'EDT' THEN wall + INTERVAL 4 HOURS
       WHEN dst_ambiguous THEN
         CASE WHEN _occ = 1 THEN wall + INTERVAL 4 HOURS ELSE wall + INTERVAL 5 HOURS END
       WHEN _edt_ok THEN wall + INTERVAL 4 HOURS
       WHEN _est_ok THEN wall + INTERVAL 5 HOURS
  END AS ts_utc
FROM ranked"""


_ISOLF_STACK = ", ".join(f"'{h}', {col}" for h, col in ISOLF_COLUMNS.items())
_ISOLF_CASE = (
    "CASE zone_raw " + " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in c.ISOLF_TO_ZONE.items())
    + " END"
)  # fmt: skip
_REGIONS = ", ".join(f"'{r}'" for r in sorted(REGIONS))
_SRC_META = "source_file, _file_mtime AS as_of_utc, _row AS row_num"


def silver_select(src: HistorySource, view: str = "resolved") -> str:
    """SELECT over `view` producing exactly lake.contracts.source_columns(spec).

    For NYISO, `view` is nyiso_resolved_sql(...) registered as a view; for EIA and weather it is
    the Bronze rows themselves.
    """
    pub = _publisher_name()
    if src.name == "nyiso_pal":
        return f"""SELECT ptid, ts_utc AS interval_utc, name AS zone, load_mw,
       (minute(ts_utc) % 5 = 0 AND second(ts_utc) = 0) AS is_on_grid,
       {pub} AS source_file, _file_mtime AS as_of_utc, _row AS row_num
FROM {view} WHERE ptid IS NOT NULL AND ts_utc IS NOT NULL"""
    if src.silver == "nyiso_lbmp_5min":
        # A history file can include intervals after the moment it was landed (look-ahead).
        return f"""SELECT ptid, ts_utc AS interval_end_utc, name, '{src.level}' AS level,
       lbmp_usd_mwh, mcl_usd_mwh, mcc_usd_mwh, ts_utc > _file_mtime AS is_lookahead,
       date_format(ts_utc, 'yyyy-MM') AS interval_month,
       {pub} AS source_file, _file_mtime AS as_of_utc, _row AS row_num
FROM {view} WHERE ptid IS NOT NULL AND ts_utc IS NOT NULL"""
    if src.name == "nyiso_damlbmp_zone":
        return f"""SELECT ptid, ts_utc AS hour_start_utc, name, lbmp_usd_mwh, mcl_usd_mwh,
       mcc_usd_mwh, {pub} AS source_file, _file_mtime AS as_of_utc, _row AS row_num
FROM {view} WHERE ptid IS NOT NULL AND ts_utc IS NOT NULL"""
    if src.name == "nyiso_isolf":
        return f"""SELECT {_ISOLF_CASE} AS zone, ts_utc AS hour_start_utc,
       to_date(substr(source_file, 1, 8), 'yyyyMMdd') AS issue_date, load_forecast_mw,
       {_SRC_META}
FROM (
  SELECT ts_utc, {pub} AS source_file, _file_mtime, _row,
         stack({len(ISOLF_COLUMNS)}, {_ISOLF_STACK}) AS (zone_raw, load_forecast_mw)
  FROM {view} WHERE ts_utc IS NOT NULL
) WHERE {_ISOLF_CASE} IS NOT NULL"""
    if src.name == "eia_balance":
        num = "try_cast(regexp_replace(trim({}), ',', '') AS DOUBLE)"
        hour_end = (
            "coalesce(try_to_timestamp(trim(utc_time_end), 'MM/dd/yyyy h:mm:ss a'), "
            "try_to_timestamp(trim(utc_time_end), 'MM/dd/yyyy H:mm:ss'), "
            "try_to_timestamp(trim(utc_time_end), 'MM/dd/yyyy H:mm'))"
        )
        return f"""SELECT ba_code, hour_end_utc, demand_mw, forecast_mw, demand_imputed_mw,
       net_generation_mw, ba_code IN ({_REGIONS}) AS is_region, 'bulk' AS source,
       {_SRC_META}
FROM (
  SELECT trim(ba) AS ba_code, {hour_end} AS hour_end_utc,
         {num.format("demand")} AS demand_mw, {num.format("demand_forecast")} AS forecast_mw,
         {num.format("demand_imputed")} AS demand_imputed_mw,
         {num.format("net_generation")} AS net_generation_mw,
         regexp_replace({_basename()}, '_[0-9a-f]{{16}}[.]csv[.]gz$', '.csv') AS source_file,
         _file_mtime, _row
  FROM {view}
) WHERE ba_code IS NOT NULL AND ba_code <> '' AND hour_end_utc IS NOT NULL"""
    if src.name == "weather":
        return f"""SELECT point_id, try_cast(ts_utc AS TIMESTAMP) AS ts_utc,
       CASE dataset WHEN 'forecast_d1' THEN 'forecast_d1' WHEN 'isd' THEN 'actual'
         ELSE 'era5' END AS kind,
       temp_f,
       CASE dataset WHEN 'forecast_d1' THEN 'gfs_previous_day1' WHEN 'isd' THEN 'noaa_isd'
         ELSE 'era5' END AS source,
       {_basename()} AS source_file,
       coalesce(try_cast(fetched_at_utc AS TIMESTAMP), _file_mtime) AS as_of_utc,
       _row AS row_num
FROM {view} WHERE point_id IS NOT NULL AND try_cast(ts_utc AS TIMESTAMP) IS NOT NULL"""
    raise ValueError(f"no Silver shaping for {src.name}")


def insert_new_sql(target: str, source: str, spec: c.TableSpec) -> str:
    """INSERT of the deduped source rows with fresh revision columns (the MERGE's NOT MATCHED
    branch, without the join). Only valid when the target has none of these keys."""
    data_cols = [*spec.key_names, *spec.value_names, *(n for n, _ in spec.extra)]
    cols = [*data_cols, "source_file", "as_of_utc", "first_seen_utc", "last_updated_utc"]
    cols += ["revision_count", "is_final"]
    vals = [f"s.{n}" for n in data_cols] + ["s.source_file", "s.as_of_utc"]
    vals += ["current_timestamp()", "current_timestamp()", "0", c.final_expr(spec)]
    return (
        f"INSERT INTO {target} ({', '.join(cols)})\n"
        f"SELECT {', '.join(vals)} FROM ({c.dedupe_sql(source, spec)}) s"
    )


def chunk_stats_sql(spec: c.TableSpec, view: str = "silver_src") -> str:
    keys = ", ".join(spec.key_names)
    months = (
        "array_sort(collect_set(interval_month))" if "interval_month" in spec.partition_by
        else "CAST(array() AS ARRAY<STRING>)"
    )  # fmt: skip
    return (
        f"SELECT count(*) AS silver_rows, count(DISTINCT {keys}) AS distinct_keys, "
        f"min({spec.event_col}) AS lo, max({spec.event_col}) AS hi, {months} AS months "
        f"FROM {view}"
    )


def parse_stats_sql(view: str = "resolved") -> str:
    return (
        "SELECT count(*) AS bronze_rows, count_if(wall IS NULL) AS unparsed_ts, "
        "count_if(wall IS NOT NULL AND ts_utc IS NULL) AS dst_gap_dropped, "
        f"count_if(dst_ambiguous) AS dst_ambiguous FROM {view}"
    )


def target_rows_sql(target: str, spec: c.TableSpec, lo, hi, months=()) -> str:
    where = f"{spec.event_col} >= {_ts(lo)} AND {spec.event_col} <= {_ts(hi)}"
    if months:
        where = f"interval_month IN ({_q(months)}) AND {where}"
    return f"SELECT count(*) AS n FROM {target} WHERE {where}"


def merge_prune(spec: c.TableSpec, lo, hi, months=()) -> str:
    prune = f"t.{spec.event_col} >= {_ts(lo)} AND t.{spec.event_col} <= {_ts(hi)}"
    if months:
        prune = f"t.interval_month IN ({_q(months)}) AND {prune}"
    return prune


def gold_year_windows(first_year: int, last_year: int) -> list[tuple[str, str, str]]:
    """[(label, start_sql, end_sql)] one per calendar year (UTC)."""
    return [
        (str(y), f"TIMESTAMP '{y}-01-01 00:00:00'", f"TIMESTAMP '{y + 1}-01-01 00:00:00'")
        for y in range(first_year, last_year + 1)
    ]


EXPORT_DEFAULT = (
    "ba_hour", "nyiso_zone_hour", "node_price_hour", "ba_error_norm", "ba_quality",
)  # fmt: skip
GOLD_ORDER = ("ba_quality", "ba_hour", "nyiso_zone_hour", "node_price_hour", "ba_error_norm")
GOLD_YEARLY = {
    "ba_hour": gold.ba_hour_select,
    "nyiso_zone_hour": gold.nyiso_zone_hour_select,
    "node_price_hour": gold.node_price_hour_select,
}


def gold_window_select(table: str, n: gold.Names, start: str, end: str) -> str:
    """The shared Gold SELECT clamped to hour_start_utc in [start, end), the MERGE prune range.

    Any row outside the prune is invisible to the MERGE, so it would be inserted as a duplicate
    (or, after a dedupe, replace a full hour with a partial one). The RT filters in lake.gold
    used to read up to end + 5 min and emitted exactly such a row for the hour starting at
    `end`; they are fixed now, and this clamp keeps the yearly MERGE safe regardless.
    """
    return (
        f"SELECT * FROM ({GOLD_YEARLY[table](n, start, end)}) "
        f"WHERE hour_start_utc >= {start} AND hour_start_utc < {end}"
    )


NORM_HISTORY_END = "(current_timestamp() - INTERVAL 7 DAYS)"


def gold_overwrite_sql(table: str, n: gold.Names, catalog: str, prefix: str) -> str:
    """Full recompute of a small Gold table (all keys come from one SELECT)."""
    spec = c.GOLD[table]
    cols = ", ".join(name for name, _ in spec.keys + spec.values + spec.extra)
    select = (
        gold.ba_quality_select(n) if table == "ba_quality"
        else gold.ba_error_norm_select(n, NORM_HISTORY_END)
    )  # fmt: skip
    return f"INSERT OVERWRITE TABLE {spec.fqn(catalog, prefix)}\nSELECT {cols} FROM ({select})"


# --------------------------------------------------------------------------- Spark runner


def _retry(fn, what: str, attempts: int = 4, wait: float = 30.0):
    """Retry Delta write conflicts (the live stream MERGEs into the same tables)."""
    for i in range(1, attempts + 1):
        try:
            return fn()
        except Exception as exc:  # pyspark raises different classes on Connect vs classic
            msg = str(exc)
            if i == attempts or not ("Concurrent" in msg or "DELTA_CONCURRENT" in msg):
                raise
            print(json.dumps({"event": "retry_conflict", "what": what, "attempt": i}))
            time.sleep(wait * i)
    return None


class _Phases:
    """Wall-clock seconds per phase of one chunk (printed with chunk_done)."""

    def __init__(self) -> None:
        self.t, self.out = time.monotonic(), {}

    def mark(self, name: str) -> None:
        now = time.monotonic()
        self.out[name] = round(now - self.t, 1)
        self.t = now


def _log(event: str, **kw) -> None:
    print(json.dumps({"event": event, **kw}, default=str), flush=True)


class HistoryBatch:
    def __init__(
        self, spark, *, catalog=c.CATALOG, prefix=c.SCHEMA_PREFIX, run_id="", dbutils=None
    ):
        self.spark, self.catalog, self.prefix, self.dbutils = spark, catalog, prefix, dbutils
        self.volume = c.volume_root(catalog, prefix)
        self.bronze_schema = c.schema("bronze", catalog, prefix)
        self.ops = c.schema("ops", catalog, prefix)
        self.run_id = run_id or datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        self.names = gold.Names(catalog, prefix)
        self._done_cache: dict[tuple[str, str], set[str]] = {}

    # ---- setup
    def setup(self) -> None:
        from streaming import pipeline

        pipeline.setup(self.spark, self.catalog, self.prefix)  # schemas, Silver/Gold, ref_*
        for s in SOURCES.values():
            self.spark.sql(
                f"CREATE TABLE IF NOT EXISTS {self.bronze_schema}.{s.bronze} "
                f"({s.bronze_columns}, {META_COLS}) USING DELTA PARTITIONED BY (_chunk)"
            )
        self.spark.sql(
            f"CREATE TABLE IF NOT EXISTS {self.ops}.batch_files ({BATCH_FILES_DDL}) USING DELTA"
        )
        self.spark.sql(
            f"CREATE TABLE IF NOT EXISTS {self.ops}.batch_chunks ({BATCH_CHUNKS_DDL}) USING DELTA"
        )

    # ---- bookkeeping
    def _done(self, src: HistorySource, stage: str) -> set[str]:
        """Files already through `stage` (cached per run; _record keeps it current)."""
        key = (src.name, stage)
        if key in self._done_cache:
            return self._done_cache[key]
        rows = self.spark.sql(
            f"SELECT DISTINCT file_path FROM {self.ops}.batch_files "
            f"WHERE source = '{src.name}' AND stage = '{stage}'"
        ).collect()
        self._done_cache[key] = {r[0] for r in rows}
        return self._done_cache[key]

    def _record(self, src, chunk, stage, counts: dict[str, int], mtimes: dict[str, datetime]):
        if not counts:
            return
        self._done(src, stage).update(counts)
        rows = [
            (src.name, chunk, p, mtimes.get(p), stage, int(n), self.run_id)
            for p, n in counts.items()
        ]
        df = self.spark.createDataFrame(
            rows, "source STRING, chunk STRING, file_path STRING, file_mtime TIMESTAMP, "
            "stage STRING, rows BIGINT, run_id STRING"
        ).selectExpr("*", "current_timestamp() AS processed_utc")  # fmt: skip
        df.write.mode("append").saveAsTable(f"{self.ops}.batch_files")

    # ---- bronze
    def _read(self, src: HistorySource, paths: list[str]):
        spark = self.spark
        meta = [
            "regexp_replace(_metadata.file_path, '^(dbfs:|file:)', '') AS _file",
            "_metadata.file_modification_time AS _file_mtime",
        ]
        if src.kind == "nyiso_csv":
            # Header drift check in Python (one gzip line per file, in parallel), then a
            # positional read. Spark's own check (enforceSchema=false) is too strict: 2015
            # files publish a truncated header ("... Congestion ($/MWH").
            check_headers(paths, [h for h, _, _ in src.csv_columns])
            schema = ", ".join(f"{col} {typ}" for _, col, typ in src.csv_columns)
            df = (
                spark.read.option("header", True).option("enforceSchema", True)
                .option("mode", "PERMISSIVE").schema(schema).csv(paths)
            )  # fmt: skip
            df = df.toDF(*[col for _, col, _ in src.csv_columns])
            return df.selectExpr("*", *meta)
        if src.kind == "json":
            return spark.read.schema(WEATHER_SCHEMA).json(paths).selectExpr("*", *meta)
        # EIA: one file at a time, columns by header name (widths differ across years).
        out = None
        for p in paths:
            raw = spark.read.option("header", True).option("inferSchema", False).csv(p)
            clean = {col.replace("\ufeff", "").strip().strip('"'): col for col in raw.columns}
            missing = [h for h in EIA_REQUIRED if h not in clean]
            if missing:
                raise ValueError(f"{p}: EIA header lacks {missing}; got {list(clean)[:12]}")
            sel = [
                f"`{clean[h]}` AS {col}" if h in clean else f"CAST(NULL AS STRING) AS {col}"
                for h, col in EIA_COLUMNS.items()
            ]
            df = raw.selectExpr(*sel, *meta)
            out = df if out is None else out.unionByName(df)
        return out

    def bronze_chunk(self, src: HistorySource, chunk: str, paths: list[str]) -> dict[str, int]:
        from pyspark.sql import functions as F

        ph = _Phases()
        done = self._done(src, "bronze")
        new = [p for p in paths if p not in done]
        if not new:
            return {}
        table = f"{self.bronze_schema}.{src.bronze}"
        # Repair a crash between an earlier append and its log row: drop those rows first.
        _retry(lambda: self.spark.sql(
            f"DELETE FROM {table} WHERE _chunk = '{chunk}' AND _file IN ({_q(new)})"
        ), f"bronze_delete {src.name} {chunk}")  # fmt: skip
        ph.mark("done_and_delete")
        df = self._read(src, new).select(
            "*",
            F.monotonically_increasing_id().alias("_row"),
            F.lit(chunk).alias("_chunk"),
            F.current_timestamp().alias("_ingested_utc"),
        )
        ph.mark("header_check")
        # One gzip file = one read task = one tiny Parquet file; repartition (after the row
        # ids are assigned) so Bronze does not accumulate hundreds of files per chunk.
        df.repartition(8).write.mode("append").option("mergeSchema", "false").saveAsTable(table)
        ph.mark("read_append")
        stats = self.spark.sql(
            f"SELECT _file, count(*) AS n, max(_file_mtime) AS mt FROM {table} "
            f"WHERE _chunk = '{chunk}' AND _file IN ({_q(new)}) GROUP BY _file"
        ).collect()
        counts = {r["_file"]: r["n"] for r in stats}
        mtimes = {r["_file"]: r["mt"] for r in stats}
        for p in new:  # an empty file still counts as processed
            counts.setdefault(p, 0)
        self._record(src, chunk, "bronze", counts, mtimes)
        ph.mark("count_record")
        _log("bronze_phases", source=src.name, chunk=chunk, files=len(new), **ph.out)
        return counts

    # ---- silver
    def silver_chunk(self, src: HistorySource, chunk: str, paths: list[str]) -> dict | None:
        t0 = time.monotonic()
        ph = _Phases()
        spark = self.spark
        bronze_done = self._done(src, "bronze")
        silver_done = self._done(src, "silver")
        pending = [p for p in paths if p in bronze_done and p not in silver_done]
        if not pending:
            return None
        ph.mark("done_queries")
        spec = c.SILVER[src.silver]
        target = spec.fqn(self.catalog, self.prefix)
        table = f"{self.bronze_schema}.{src.bronze}"
        spark.sql(
            f"SELECT * FROM {table} WHERE _chunk = '{chunk}' AND _file IN ({_q(pending)})"
        ).createOrReplaceTempView("hist_src")
        stats: dict = {"unparsed_ts": 0, "dst_gap_dropped": 0, "dst_ambiguous": 0}
        # Serverless has no .cache(): materialize the parsed chunk once in a staging Delta
        # table, so the DST window, the stats and the MERGE do not each re-read Bronze.
        stage = f"{self.ops}._stage_{src.name}"
        if src.kind == "nyiso_csv":
            spark.sql(f"CREATE OR REPLACE TABLE {stage} AS {nyiso_resolved_sql(src)}")
            ph.mark("stage")
            stats.update(spark.sql(parse_stats_sql(stage)).collect()[0].asDict())
            spark.sql(silver_select(src, stage)).createOrReplaceTempView("silver_src")
        else:
            stats["bronze_rows"] = spark.sql("SELECT count(*) FROM hist_src").collect()[0][0]
            spark.sql(f"CREATE OR REPLACE TABLE {stage} AS {silver_select(src, 'hist_src')}")
            ph.mark("stage")
            spark.sql(f"SELECT * FROM {stage}").createOrReplaceTempView("silver_src")
        agg = spark.sql(chunk_stats_sql(spec)).collect()[0].asDict()
        ph.mark("stats")
        months = list(agg.pop("months") or [])
        lo, hi = agg.pop("lo"), agg.pop("hi")
        stats.update(agg)
        stats["duplicate_rows"] = stats["silver_rows"] - stats["distinct_keys"]
        ins = upd = 0
        mode = "none"
        if lo is not None:
            existing = spark.sql(target_rows_sql(target, spec, lo, hi, months)).collect()[0][0]
            ph.mark("target_check")
            live_edge = _months_ago(LIVE_WINDOW_MONTHS)
            old_enough = hi.strftime("%Y-%m") < live_edge
            if existing == 0 and old_enough:
                mode = "insert"
                res = _retry(lambda: spark.sql(insert_new_sql(target, "silver_src", spec))
                             .collect(), f"insert {src.name} {chunk}")  # fmt: skip
                ins = _metric(res, "num_inserted_rows")
            else:
                mode = "merge"
                sql = c.merge_sql(target, "silver_src", spec, merge_prune(spec, lo, hi, months))
                res = _retry(lambda: spark.sql(sql).collect(), f"merge {src.name} {chunk}")
                ins, upd = _metric(res, "num_inserted_rows"), _metric(res, "num_updated_rows")
        ph.mark("write")
        self._record(src, chunk, "silver", {p: 0 for p in pending}, {})
        row = {
            "source": src.name, "chunk": chunk, "files": len(pending), "write_mode": mode,
            "rows_inserted": ins, "rows_updated": upd, "min_event_utc": lo, "max_event_utc": hi,
            "seconds": round(time.monotonic() - t0, 1), **stats,
        }  # fmt: skip
        self._chunk_log(row)
        ph.mark("record")
        _log("silver_phases", source=src.name, chunk=chunk, **ph.out)
        return row

    def _chunk_log(self, row: dict) -> None:
        cols = [x.strip().split(" ")[0] for x in BATCH_CHUNKS_DDL.split(",")]
        vals = {
            **row,
            "run_id": self.run_id,
            "processed_utc": datetime.now(UTC).replace(tzinfo=None),
        }
        self.spark.createDataFrame([tuple(vals.get(k) for k in cols)], BATCH_CHUNKS_DDL).write.mode(
            "append"
        ).saveAsTable(f"{self.ops}.batch_chunks")

    def run_source(self, src: HistorySource, steps, start=None, end=None, max_chunks=0) -> list:
        root = f"{self.volume}/{src.path}"
        paths = list_files(root, src.suffix) if os.path.isdir(root) else []
        chunks = plan_chunks(src, paths, start, end)
        _log("source_plan", source=src.name, files=len(paths), chunks=len(chunks))
        results, worked = [], 0
        for chunk, files in chunks.items():
            if max_chunks and worked >= max_chunks:
                _log("source_stopped", source=src.name, reason="max_chunks", next_chunk=chunk)
                break
            t0 = time.monotonic()
            b = self.bronze_chunk(src, chunk, files) if "bronze" in steps else {}
            s = self.silver_chunk(src, chunk, files) if "silver" in steps else None
            if b or s:
                worked += 1
                _log("chunk_done", source=src.name, chunk=chunk, bronze_files=len(b),
                     bronze_rows=sum(b.values()), silver=s,
                     seconds=round(time.monotonic() - t0, 1))  # fmt: skip
                results.append((chunk, s))
        return results

    # ---- gold
    def build_gold(self, tables=GOLD_ORDER, first_year=None, last_year=None) -> dict:
        from streaming import pipeline

        spark = self.spark
        refs = pipeline.refresh_reference(
            spark, self.volume, self.catalog, self.prefix, self.dbutils
        )
        _log("reference_loaded", tables=refs)
        if first_year is None or last_year is None:
            lo, hi = self._data_years()
            first_year, last_year = first_year or lo, last_year or hi
        out = {}
        for table in GOLD_ORDER:
            if table not in tables:
                continue
            t0 = time.monotonic()
            spec = c.GOLD[table]
            fqn = spec.fqn(self.catalog, self.prefix)
            if table in GOLD_YEARLY:
                for label, start, end in gold_year_windows(first_year, last_year):
                    src = gold_window_select(table, self.names, start, end)
                    spark.sql(src).createOrReplaceTempView("gold_src")
                    prune = f"t.hour_start_utc >= {start} AND t.hour_start_utc < {end}"
                    sql = c.upsert_sql(fqn, "gold_src", spec, prune=prune)
                    _retry(lambda s=sql: spark.sql(s).collect(), f"gold {table} {label}")
            else:
                _retry(lambda t=table: spark.sql(
                    gold_overwrite_sql(t, self.names, self.catalog, self.prefix)
                ).collect(), f"gold {table}")  # fmt: skip
            n = spark.sql(f"SELECT count(*) FROM {fqn}").collect()[0][0]
            out[table] = {"rows": n, "seconds": round(time.monotonic() - t0, 1)}
            _log("gold_done", table=table, years=[first_year, last_year], **out[table])
        return out

    def _data_years(self) -> tuple[int, int]:
        s = self.names
        row = self.spark.sql(
            f"""SELECT least(
                  (SELECT min(hour_end_utc) FROM {s.s("eia_ba_hour")}),
                  (SELECT min(interval_utc) FROM {s.s("nyiso_load_5min")})) AS lo"""
        ).collect()[0]
        lo = row["lo"].year if row["lo"] else datetime.now(UTC).year
        return lo, datetime.now(UTC).year + (datetime.now(UTC).month == 12)

    # ---- export
    def export(self, tables=EXPORT_DEFAULT) -> list[dict]:
        from streaming import pipeline

        extra = {
            "ba_error_norm": ("window_end", ("p90_abs_pct_error",)),
            "ba_quality": ("updated_utc", ("bias_pct",)),
        }
        spec = {t: pipeline.EXPORT_TABLES.get(t) or extra[t] for t in tables}
        # Timestamp first: Snowflake orders runs by RUN_ID as a string, like the stream's ids.
        run_id = f"{pipeline.new_run_id()}_history"
        manifests = pipeline.export_gold(
            self.spark, self.volume, self.catalog, self.prefix, datetime(1970, 1, 1), run_id,
            tables=spec,
        )  # fmt: skip
        _log("export_done", run_id=run_id, exports=[(m["table"], m["rows"]) for m in manifests])
        return manifests


def _metric(result, name: str) -> int:
    if not result:
        return 0
    d = result[0].asDict()
    return int(d.get(name) or 0)


def _months_ago(n: int, today: date | None = None) -> str:
    today = today or datetime.now(UTC).date()
    y, m = today.year, today.month - n
    while m < 1:
        y, m = y - 1, m + 12
    return f"{y:04d}-{m:02d}"
