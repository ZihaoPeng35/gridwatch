"""Live pipeline on Databricks: Auto Loader -> Bronze append -> Silver MERGE -> Gold -> exports.

One scheduled run (every ~15 min) does, in order:
1. `refresh_reference`: reload ref_* tables when a newer Cloud SQL export landed.
2. For every live source: Auto Loader (`cloudFiles`, explicit schema) over the Volume with
   `trigger(availableNow=True)` and a checkpoint. Each micro-batch, in `foreachBatch`:
   append the sightings to Bronze (every version kept), shape them to the Silver contract and
   MERGE (lake.contracts.merge_sql: dedupe, latest version wins, update only on change),
   then log rows in/inserted/updated and lag to ops.stream_batches.
3. Gold refresh for a recent window with the same SQL the batch uses (lake.gold), and the
   Q4 live alerts.
4. Export the Gold rows this run touched as Parquet + a manifest into the Volume's exports/;
   volume-sync copies them to GCS for Snowflake.

Why availableNow: Free Edition serverless only allows AvailableNow/Once triggers. A checkpointed
availableNow stream processes exactly the files that arrived since the last run, then stops,
so a scheduled job gives incremental, exactly-once file processing without an always-on cluster.
"""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from ingest.eia import REGIONS
from lake import contracts as c
from lake import gold

NYISO_SCHEMA = (
    "source STRING, dataset STRING, entity STRING, ptid BIGINT, ts_local STRING, "
    "tz_abbrev STRING, ts_utc STRING, load_mw DOUBLE, lbmp_usd_mwh DOUBLE, mcl_usd_mwh DOUBLE, "
    "mcc_usd_mwh DOUBLE, load_forecast_mw DOUBLE, is_lookahead BOOLEAN, source_file STRING, "
    "row_num BIGINT, fetched_at_utc STRING"
)
EIA_SCHEMA = (
    "source STRING, dataset STRING, entity STRING, entity_name STRING, type STRING, "
    "period STRING, period_utc STRING, value_mwh DOUBLE, value_units STRING, is_future BOOLEAN, "
    "row_num BIGINT, fetched_at_utc STRING"
)
WEATHER_SCHEMA = (
    "source STRING, dataset STRING, point_id STRING, ts_utc STRING, temp_f DOUBLE, "
    "model STRING, fetched_at_utc STRING, row_num BIGINT"
)

_TS = "CAST(ts_utc AS TIMESTAMP)"
_ASOF = "CAST(fetched_at_utc AS TIMESTAMP) AS as_of_utc"
_ISOLF_CASE = (
    "CASE entity " + " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in c.ISOLF_TO_ZONE.items()) + " END"
)
_REGIONS = ", ".join(f"'{r}'" for r in sorted(REGIONS))


@dataclass(frozen=True)
class LiveStream:
    name: str
    path: str  # relative to the Volume root
    schema: str
    bronze: str  # bronze table name
    silver: str  # lake.contracts.SILVER key
    select: str  # SQL over view `batch_src` producing lake.contracts.source_columns(spec)
    lag_filter: str | None = None  # rows that are actuals (lag = now - newest actual); None = n/a


STREAMS: tuple[LiveStream, ...] = (
    LiveStream(
        "nyiso_pal",
        "bronze/normalized/nyiso/pal",
        NYISO_SCHEMA,
        "nyiso_normalized",
        "nyiso_load_5min",
        f"""SELECT CAST(ptid AS INT) AS ptid, {_TS} AS interval_utc, entity AS zone, load_mw,
       (minute({_TS}) % 5 = 0 AND second({_TS}) = 0) AS is_on_grid,
       source_file, {_ASOF}, row_num
FROM batch_src WHERE ptid IS NOT NULL AND ts_utc IS NOT NULL""",
        lag_filter="true",
    ),
    *(
        LiveStream(
            f"nyiso_{ds}",
            f"bronze/normalized/nyiso/{ds}",
            NYISO_SCHEMA,
            "nyiso_normalized",
            "nyiso_lbmp_5min",
            f"""SELECT CAST(ptid AS INT) AS ptid, {_TS} AS interval_end_utc, entity AS name,
       '{level}' AS level, lbmp_usd_mwh, mcl_usd_mwh, mcc_usd_mwh, is_lookahead,
       date_format({_TS}, 'yyyy-MM') AS interval_month, source_file, {_ASOF}, row_num
FROM batch_src WHERE ptid IS NOT NULL AND ts_utc IS NOT NULL""",
            lag_filter="NOT is_lookahead",
        )
        for ds, level in (("realtime_zone", "zone"), ("realtime_gen", "gen"))
    ),
    LiveStream(
        "nyiso_damlbmp_zone",
        "bronze/normalized/nyiso/damlbmp_zone",
        NYISO_SCHEMA,
        "nyiso_normalized",
        "nyiso_dam_lbmp_hour",
        f"""SELECT CAST(ptid AS INT) AS ptid, {_TS} AS hour_start_utc, entity AS name,
       lbmp_usd_mwh, mcl_usd_mwh, mcc_usd_mwh, source_file, {_ASOF}, row_num
FROM batch_src WHERE ptid IS NOT NULL AND ts_utc IS NOT NULL""",
    ),
    LiveStream(
        "nyiso_isolf",
        "bronze/normalized/nyiso/isolf",
        NYISO_SCHEMA,
        "nyiso_normalized",
        "nyiso_load_forecast_hour",
        f"""SELECT {_ISOLF_CASE} AS zone, {_TS} AS hour_start_utc,
       to_date(substr(source_file, 1, 8), 'yyyyMMdd') AS issue_date, load_forecast_mw,
       source_file, {_ASOF}, row_num
FROM batch_src WHERE ts_utc IS NOT NULL AND {_ISOLF_CASE} IS NOT NULL""",
    ),
    LiveStream(
        "eia_region_data",
        "bronze/normalized/eia/region_data",
        EIA_SCHEMA,
        "eia_normalized",
        "eia_ba_hour",
        # The API sends D and DF as separate rows; one Silver row per (BA, hour) per version.
        f"""SELECT entity AS ba_code, CAST(period_utc AS TIMESTAMP) AS hour_end_utc,
       max(CASE WHEN type = 'D' THEN value_mwh END) AS demand_mw,
       max(CASE WHEN type = 'DF' THEN value_mwh END) AS forecast_mw,
       CAST(NULL AS DOUBLE) AS demand_imputed_mw, CAST(NULL AS DOUBLE) AS net_generation_mw,
       entity IN ({_REGIONS}) AS is_region, 'api' AS source,
       max(element_at(split(_file, '/'), -1)) AS source_file,
       CAST(fetched_at_utc AS TIMESTAMP) AS as_of_utc, max(row_num) AS row_num
FROM batch_src WHERE entity IS NOT NULL AND period_utc IS NOT NULL
GROUP BY entity, period_utc, fetched_at_utc""",
        lag_filter="demand_mw IS NOT NULL",
    ),
    LiveStream(
        "weather_live",
        "bronze/normalized/weather",
        WEATHER_SCHEMA,
        "weather_normalized",
        "weather_hour",
        f"""SELECT point_id, {_TS} AS ts_utc,
       CASE dataset WHEN 'forecast_d1' THEN 'forecast_d1' WHEN 'era5' THEN 'era5'
            ELSE 'actual' END AS kind,
       temp_f, coalesce(model, source) AS source,
       element_at(split(_file, '/'), -1) AS source_file, {_ASOF}, row_num
FROM batch_src WHERE point_id IS NOT NULL AND ts_utc IS NOT NULL""",
        lag_filter="kind = 'actual'",
    ),
)

REF_DDL = {
    "balancing_authority": (
        "ba_code STRING, ba_name STRING, region_code STRING, time_zone STRING, "
        "publishes_forecast BOOLEAN, is_region BOOLEAN, valid_from TIMESTAMP, "
        "valid_to TIMESTAMP, is_current BOOLEAN, source STRING"
    ),
    "nyiso_zone": (
        "ptid INT, zone_name STRING, isolf_name STRING, valid_from TIMESTAMP, "
        "valid_to TIMESTAMP, is_current BOOLEAN"
    ),
    "price_node": (
        "ptid INT, node_name STRING, level STRING, valid_from TIMESTAMP, valid_to TIMESTAMP, "
        "is_current BOOLEAN"
    ),
    "weather_point": (
        "point_id STRING, place_name STRING, state STRING, lat DOUBLE, lon DOUBLE, "
        "census_geoid STRING"
    ),
    "ba_weather_weight": (
        "ba_code STRING, point_id STRING, population BIGINT, weight DOUBLE, "
        "census_vintage INT, valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN"
    ),
}

EXPORT_TABLES = {
    # gold table -> (time column for the manifest range, measure columns summed in the manifest)
    "ba_hour": ("hour_start_utc", ("demand_mw", "forecast_mw")),
    "nyiso_zone_hour": ("hour_start_utc", ("actual_mw", "da_forecast_mw")),
    "node_price_hour": ("hour_start_utc", ("rt_lbmp_avg",)),
    "live_alerts": ("hour_start_utc", ("abs_pct_error",)),
}
# The micro-batch log (ops, not Gold) goes to the warehouse too: stream metrics for the evidence
# and the live panel. Its rows are written while the streams run, before the Gold refresh.
STREAM_LOG_EXPORT = {
    "stream_batches": ("processed_utc", ("rows_in", "rows_inserted", "rows_updated")),
}


def export_spec(table: str) -> tuple[c.TableSpec, str]:
    """(table spec, version column the export filters on) for an exported table."""
    if table == c.STREAM_BATCHES.name:
        return c.STREAM_BATCHES, c.STREAM_BATCHES.event_col  # written once, never revised
    return c.GOLD[table], "updated_utc"


def setup(spark, catalog: str = c.CATALOG, prefix: str = c.SCHEMA_PREFIX) -> None:
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    for stmt in c.all_ddl(catalog, prefix):
        spark.sql(stmt)
    # Additive schema evolution: CREATE TABLE IF NOT EXISTS never adds a column that a later
    # contract version introduced, so add missing columns in place (never drop or retype).
    for spec in [*c.SILVER.values(), *c.GOLD.values(), c.STREAM_BATCHES]:
        have = {f.name for f in spark.table(spec.fqn(catalog, prefix)).schema.fields}
        missing = [(n, t) for n, t in spec.columns if n not in have]
        if missing:
            cols = ", ".join(f"{n} {t}" for n, t in missing)
            spark.sql(f"ALTER TABLE {spec.fqn(catalog, prefix)} ADD COLUMNS ({cols})")
    bronze = c.schema("bronze", catalog, prefix)
    for s in STREAMS:
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {bronze}.{s.bronze} ({s.schema}, _file STRING, "
            f"_ingested_utc TIMESTAMP) USING DELTA"
        )
    silver = c.schema("silver", catalog, prefix)
    for t, cols in REF_DDL.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS {silver}.ref_{t} ({cols}) USING DELTA")


def refresh_reference(spark, volume: str, catalog: str, prefix: str, dbutils=None) -> dict:
    """Overwrite ref_<table> from the newest reference/<table>/*.csv (names sort by date)."""
    silver = c.schema("silver", catalog, prefix)
    loaded = {}
    for t, cols in REF_DDL.items():
        files = _list_csv(f"{volume}/reference/{t}", dbutils)
        if not files:
            continue
        newest = max(files)[1]  # latest modification time; names only sort within a day
        types = dict(col.strip().rsplit(" ", 1) for col in cols.split(","))
        df = spark.read.option("header", True).csv(newest)
        exprs = [
            f"CAST(nullif({name}, '') AS {typ}) AS {name}" if name in df.columns
            else f"CAST(NULL AS {typ}) AS {name}"
            for name, typ in types.items()
        ]  # fmt: skip
        df.selectExpr(*exprs).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
            f"{silver}.ref_{t}"
        )
        loaded[t] = newest.rsplit("/", 1)[-1]
    return loaded


def _list_csv(path: str, dbutils) -> list[tuple[float, str]]:
    """(modification time, path) of the CSV files in a directory; missing dir = []."""
    import os

    if dbutils is not None:
        try:
            return [
                (f.modificationTime / 1000, f.path) for f in dbutils.fs.ls(path)
                if f.path.endswith(".csv")
            ]  # fmt: skip
        except Exception:  # missing directory
            return []
    if not os.path.isdir(path):
        return []
    return [
        (os.path.getmtime(f"{path}/{f}"), f"{path}/{f}")
        for f in os.listdir(path)
        if f.endswith(".csv")
    ]


def _path_exists(path: str) -> bool:
    import os

    return os.path.isdir(path)  # /Volumes is mounted as a file system on serverless


def _sql_ts(value) -> str:
    return f"TIMESTAMP '{value:%Y-%m-%d %H:%M:%S}'"


def make_batch_handler(spark_session_of, s: LiveStream, catalog: str, prefix: str):
    spec = c.SILVER[s.silver]
    target = spec.fqn(catalog, prefix)
    bronze = f"{c.schema('bronze', catalog, prefix)}.{s.bronze}"
    ops = c.STREAM_BATCHES.fqn(catalog, prefix)

    def handle(batch_df, batch_id: int) -> None:
        spark = spark_session_of(batch_df)
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        rows_in = batch_df.count()
        if rows_in == 0:
            return
        batch_df.write.mode("append").saveAsTable(bronze)
        batch_df.createOrReplaceTempView("batch_src")
        shaped = spark.sql(s.select)
        shaped.createOrReplaceTempView("silver_src")
        stats = spark.sql(
            f"SELECT min({spec.event_col}) AS lo, max({spec.event_col}) AS hi FROM silver_src"
        ).collect()[0]
        if stats["lo"] is None:
            return
        prune = f"t.{spec.event_col} >= {_sql_ts(stats['lo'])}"
        if "interval_month" in spec.partition_by:
            months = [
                r[0] for r in spark.sql("SELECT DISTINCT interval_month FROM silver_src").collect()
            ]
            prune += " AND t.interval_month IN (" + ", ".join(f"'{m}'" for m in months) + ")"
        result = spark.sql(c.merge_sql(target, "silver_src", spec, prune)).collect()
        ins = upd = 0
        if result:
            r = result[0].asDict()
            ins, upd = int(r.get("num_inserted_rows", 0)), int(r.get("num_updated_rows", 0))
        newest, lag = stats["hi"], "NULL"
        if s.lag_filter is not None:
            newest = spark.sql(
                f"SELECT max({spec.event_col}) AS m FROM silver_src WHERE {s.lag_filter}"
            ).collect()[0]["m"]
            if newest is not None:
                lag = f"{(datetime.now(UTC).replace(tzinfo=None) - newest).total_seconds():.1f}"
        newest_sql = _sql_ts(newest) if newest is not None else "NULL"
        spark.sql(
            f"INSERT INTO {ops} VALUES ('{s.name}', {batch_id}, current_timestamp(), {rows_in}, "
            f"{ins}, {upd}, {newest_sql}, {lag})"
        )

    return handle


def run_streams(spark, volume: str, checkpoints: str, catalog: str, prefix: str, only=None) -> None:
    for s in STREAMS:
        if only and s.name not in only:
            continue
        src = f"{volume}/{s.path}"
        if not _path_exists(src):
            print(json.dumps({"event": "stream_skipped", "stream": s.name, "reason": "no source"}))
            continue
        reader = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("pathGlobFilter", "*.jsonl.gz")
            .option("cloudFiles.includeExistingFiles", "true")
            .schema(s.schema)
            .load(src)
            .selectExpr("*", "_metadata.file_path AS _file", "current_timestamp() AS _ingested_utc")
        )
        q = (
            reader.writeStream.foreachBatch(
                make_batch_handler(lambda df: df.sparkSession, s, catalog, prefix)
            )
            .option("checkpointLocation", f"{checkpoints}/{s.name}")
            .trigger(availableNow=True)
            .queryName(s.name)
            .start()
        )
        q.awaitTermination()


def gold_window(hours_back: int, hours_ahead: int = 36) -> tuple[str, str]:
    """[start, end) of the live Gold refresh, on whole hours.

    Both bugs reconciliation caught came from a mid-hour start: the first hour was rebuilt
    from a few 5-minute intervals (wrong value), and the upsert's prune `t.hour_start_utc >=
    start` hid the existing row of that hour from the MERGE, so it was inserted again
    (duplicate keys). The source's first hour must equal the prune bound.
    """
    start = f"date_trunc('HOUR', current_timestamp() - INTERVAL {hours_back} HOURS)"
    end = f"date_trunc('HOUR', current_timestamp() + INTERVAL {hours_ahead} HOURS)"
    return start, end


ALERT_HOURS = 48  # live alerts are recomputed for the last 48 hours on every run


def alerts_window_start(started: datetime) -> datetime:
    """First hour of the live-alert window: the run recomputes every alert from here on.

    It goes into the live_alerts manifest as `window_start`, so the warehouse can delete the
    alerts Gold cleared anywhere in the window. The range of the exported rows is not enough: an
    alert cleared before the earliest alert still standing would stay in Snowflake.
    """
    return (started - timedelta(hours=ALERT_HOURS)).replace(minute=0, second=0, microsecond=0)


def refresh_gold(spark, catalog: str, prefix: str, hours_back: int = 72) -> datetime:
    """Recompute the live window of Gold with the shared SQL; returns the refresh start time."""
    started = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    n = gold.Names(catalog, prefix)
    start, end = gold_window(hours_back)
    for table, select in (
        ("ba_hour", gold.ba_hour_select(n, start, end)),
        ("nyiso_zone_hour", gold.nyiso_zone_hour_select(n, start, end)),
        ("node_price_hour", gold.node_price_hour_select(n, start, end)),
    ):
        spark.sql(select).createOrReplaceTempView("gold_src")
        spec = c.GOLD[table]
        spark.sql(c.upsert_sql(spec.fqn(catalog, prefix), "gold_src", spec,
                               prune=f"t.hour_start_utc >= {start}"))  # fmt: skip
    alerts_start = _sql_ts(alerts_window_start(started))
    spark.sql(gold.live_alerts_select(n, alerts_start)).createOrReplaceTempView("alerts_src")
    spark.sql(gold.live_alerts_merge(c.GOLD["live_alerts"].fqn(catalog, prefix), "alerts_src"))
    return started


def export_gold(spark, volume: str, catalog: str, prefix: str, since: datetime, run_id: str,
                tables=EXPORT_TABLES,
                windows: dict[str, datetime] | None = None) -> list[dict]:  # fmt: skip
    """Write rows updated since `since` to exports/<table>/<run_id>/ + a manifest.

    `windows` maps a table to the first hour this run recomputed in full; it is written to the
    manifest as `window_start` (live_alerts: the warehouse deletes cleared alerts from there).
    """
    manifests = []
    for table, (tcol, measures) in tables.items():
        spec, version_col = export_spec(table)
        fqn = spec.fqn(catalog, prefix)
        df = spark.sql(f"SELECT * FROM {fqn} WHERE {version_col} >= {_sql_ts(since)}")
        agg = ", ".join(
            [f"count(*) AS rows, min({tcol}) AS lo, max({tcol}) AS hi"]
            + [f"sum({m}) AS sum_{m}" for m in measures]
        )
        df.createOrReplaceTempView("export_src")
        stats = spark.sql(f"SELECT {agg} FROM export_src").collect()[0].asDict()
        if not stats["rows"]:
            continue
        out = f"{volume}/exports/{table}/{run_id}"
        # Small files for volume-sync (Cloud Run copies each file in memory).
        df.write.mode("overwrite").option("maxRecordsPerFile", 500_000).parquet(out)
        manifest = {
            "table": table,
            "run_id": run_id,
            "rows": int(stats["rows"]),
            "min_key": str(stats["lo"]),
            "max_key": str(stats["hi"]),
            "sums": {m: stats[f"sum_{m}"] for m in measures},
            "since_utc": since.isoformat() + "Z",
        }
        if windows and table in windows:
            manifest["window_start"] = f"{windows[table]:%Y-%m-%d %H:%M:%S}"
        _write_text(f"{volume}/exports/_manifests/{table}/{run_id}.json", json.dumps(manifest))
        manifests.append(manifest)
    return manifests


def _write_text(path: str, text: str) -> None:
    import os

    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:  # Volumes are mounted as files on serverless
        fh.write(text)


def new_run_id(now: datetime | None = None) -> str:
    now = now or datetime.now(UTC)
    return f"{now:%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:6]}"


def run(spark, *, catalog=c.CATALOG, prefix=c.SCHEMA_PREFIX, streams=None, gold_hours=72,
        export=True, dbutils=None) -> dict:  # fmt: skip
    t0 = time.monotonic()
    volume, checkpoints = c.volume_root(catalog, prefix), c.checkpoint_root(catalog, prefix)
    setup(spark, catalog, prefix)
    refs = refresh_reference(spark, volume, catalog, prefix, dbutils)
    streams_started = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    run_streams(spark, volume, checkpoints, catalog, prefix, only=streams)
    since = refresh_gold(spark, catalog, prefix, gold_hours)
    manifests = []
    if export:
        run_id = new_run_id()
        windows = {"live_alerts": alerts_window_start(since)}
        manifests = export_gold(spark, volume, catalog, prefix, since, run_id, windows=windows)
        # this run's micro-batches; the first export ships the whole log (MERGE dedupes)
        first = not _path_exists(f"{volume}/exports/_manifests/stream_batches")
        log_since = datetime(1970, 1, 1) if first else streams_started
        manifests += export_gold(spark, volume, catalog, prefix, log_since, run_id,
                                 tables=STREAM_LOG_EXPORT)  # fmt: skip
    summary = {
        "event": "gridwatch_stream_run",
        "reference_loaded": refs,
        "exports": [(m["table"], m["rows"]) for m in manifests],
        "seconds": round(time.monotonic() - t0, 1),
    }
    print(json.dumps(summary))
    return summary
