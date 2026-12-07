# Interfaces between stages

Agreed paths, schemas and names. Change them only after the team agrees.
Status legend: **live** (deployed), **agreed** (team signed off), **proposed** (draft).

## Accounts and cloud resources

| Item | Value | Notes |
|---|---|---|
| GCP project | `<project>` in us-central1 (ID in `tools/gcp/config.local.ps1`, not in git) | trial billing, never upgraded; scripts in `tools/gcp/` |
| Landing bucket | `gs://<project>-landing` | **live**; objects auto-delete after 30 days |
| Pub/Sub topics | `gridwatch-nyiso`, `gridwatch-eia` | **live**; audit subscriptions `*-audit`, 7-day retention |
| Cloud Run jobs | `nyiso-poller` (every 5 min), `eia-poller` (hourly at :20 UTC) | **live**; runtime SA `gridwatch-poller` |
| Secret Manager | `eia-api-key` (us-central1 only: org location policy) | read only by `gridwatch-poller` |
| GitHub | `ZihaoPeng35/gridwatch` (private) | CI: ruff + pytest on every push |
| Snowflake trial | project account (identifier only in `~/.snowflake/config.toml`) | created 2026-11-25, $400 credit, **expires ~2026-12-25** |
| Databricks | Free Edition workspace _TBD_ | serverless only, `availableNow` trigger only |

## Stage 1 landing layout (proposed)

All paths are relative to the landing root, which is the same in every sink:
`gs://<bucket>/`, `/Volumes/<catalog>/<schema>/landing/`, or `data/landing/` locally.

```
bronze/raw/{source}/{dataset}/{YYYY-MM-DD}/{dataset}_{YYYYMMDD}_{sha16}.csv.gz
bronze/normalized/{source}/{dataset}/{YYYY-MM-DD}/{dataset}_{YYYYMMDD}_{sha16}.jsonl.gz
_state/{source}/{dataset}/{YYYY-MM-DD}.json        # poller-private, not for consumers
```

- `{YYYY-MM-DD}` is the **file date as named by the publisher** (NYISO: Eastern date).
- `{sha16}` = first 16 hex chars of SHA-256 of the raw bytes served. Same bytes → same
  name; a revised file → a new name. Every version is kept, so Bronze is the revision log.
- Objects are immutable once written. Consumers may rely on "a path never changes".
- `raw` is byte-for-byte what the publisher served (gzip, `mtime=0`).

### Normalized record (JSON Lines), NYISO

One record per (entity, interval) sighting in one fetched file version.

| Field | Type | Meaning |
|---|---|---|
| `source` | string | `nyiso` |
| `dataset` | string | `pal`, `realtime_zone`, `realtime_gen`, `damlbmp_zone`, `isolf` |
| `entity` | string | zone or generator name as published (`N.Y.C.`, `CAPITL`; isolf uses its own spelling, e.g. `Capitl`, plus `NYISO` total) |
| `ptid` | int \| null | NYISO point ID (null for isolf) |
| `ts_local` | string | wall time as published, ISO, no offset |
| `tz_abbrev` | string \| null | `EST`/`EDT` when the file says so (pal only) |
| `ts_utc` | string | resolved instant, `YYYY-MM-DDTHH:MM:SSZ` |
| value fields | float \| null | `load_mw` (pal); `lbmp_usd_mwh`, `mcl_usd_mwh`, `mcc_usd_mwh` (LBMP files); `load_forecast_mw` (isolf). Blank → null |
| `is_lookahead` | bool | interval was after `fetched_at_utc` (advisory / forecast at fetch time) |
| `source_file` | string | publisher filename, e.g. `20261117pal.csv` |
| `row_num` | int | 1-based line number in the raw file (header = 1) |
| `fetched_at_utc` | string | when the poller fetched this version |

**Natural key for Silver:** `(dataset, entity, ts_utc)`. Latest `fetched_at_utc` wins;
within one file, highest `row_num` wins. Nothing is final when landed.

### Open questions (stage 1 to verify)

1. **Interval convention.** `pal` timestamps start at `00:00`, `realtime_zone` at `00:05`.
   This suggests `pal` = interval start and `realtime_*` = interval end. We store the
   published time as-is and will confirm against NYISO technical bulletins / gridstatus
   before Silver derives `interval_start_utc`.
2. **Look-ahead granularity.** Beyond "now", `realtime_zone` switches from 5-min to 15-min
   steps out to ~+2.5 h (observed 2026-11-17 20:02 ET).
3. **When is an interval final?** Proposal: final once a later fetch of the next day's file
   exists, or 24 h after the interval — to agree with stage 2/3.

## Stage 1 run metrics (proposed)

The poller prints one JSON line per (dataset, file date) per run, `event = "nyiso_poll"`:
`status` (`landed | unchanged | not_modified | not_published | header_drift | error`),
`attempts`, `bytes`, `digest`, `records`, `lookahead_records`, `duplicate_keys`, `bad_rows`,
`max_actual_ts_utc`, `lag_seconds` (wall clock minus newest non-look-ahead interval; only
meaningful for real-time datasets). These feed the metrics table and `docs/evidence/`.

## EIA-930 live batch (live)

One artifact pair per hourly run, named by the SHA-256 of the data (respondent, type, period, value):

```
bronze/raw/eia/region_data/{run UTC date}/region_data_{YYYYMMDD}_{sha16}.jsonl.gz         # API pages as served, key scrubbed
bronze/normalized/eia/region_data/{run UTC date}/region_data_{YYYYMMDD}_{sha16}.jsonl.gz
```

Normalized fields: `source`, `dataset`, `entity` (respondent code), `entity_name`, `type` (`D`, `DF`),
`period` (as published, `YYYY-MM-DDTHH`, UTC), `period_utc`, `value_mwh` (null if blank),
`value_units`, `is_future`, `row_num`, `fetched_at_utc`. Window: last 48 h plus the next 24 h
(day-ahead forecasts). **Natural key for Silver:** `(entity, type, period_utc)`, latest fetch wins.

Respondents are not all BAs: a Nov 18 batch had 67 respondents = 53 BAs (52 with `DF`; SPA reports
demand only) + 14 EIA regional totals (`ingest.eia.REGIONS`: US48, CAL, CAR, CENT, FLA, MIDA, MIDW,
NE, NW, NY, SE, SW, TEN, TEX). Regional totals sum BAs already in the feed, so per-BA facts
(`FACT_BA_HOUR`) must exclude them; keep them only as a reconciliation check (sum of BAs ≈ region).

**Resolved (2026-11-25):** API `period` is the UTC hour *ending*, the same as the bulk file's
"UTC Time at End of Hour" (NYIS `2026-11-16T06` = 14,405 MW in both). Silver: `hour_end_utc = period`.

---

# Lakehouse and warehouse contracts (agreed 2026-11-25)

Everything below is binding for `ingest/`, `lake/`, `streaming/`, `batch/`, `models/` and `app/`.
Column lists are exact. The shared definitions also live in code, in `lake/contracts.py`, so the
streaming and batch paths cannot drift apart.

## Names

| Thing | Name |
|---|---|
| Databricks catalog | `workspace` (the Free Edition default). Every job takes `catalog` as a parameter |
| Databricks schemas | `gridwatch_bronze`, `gridwatch_silver`, `gridwatch_gold`, `gridwatch_ops` |
| Landing Volume | `workspace.gridwatch_bronze.landing` → `/Volumes/workspace/gridwatch_bronze/landing/`, with the same relative layout as `gs://<bucket>/` |
| Checkpoint Volume | `workspace.gridwatch_ops.checkpoints` → `/Volumes/workspace/gridwatch_ops/checkpoints/{stream}/` |
| Snowflake | Database `GRIDWATCH`. Schemas `STAGE` (landed exports), `DW` (star) and `OPS` (runs, reconciliation). Warehouse `GRIDWATCH_WH` (XSMALL, `AUTO_SUSPEND=60`) |
| Cloud SQL | PostgreSQL instance `gridwatch-ref`, database `gridwatch`, schema `ref` |

## File areas

Paths are relative to the landing root and identical in GCS and the Volume.

| Prefix | Written by | In the Volume? | Content |
|---|---|---|---|
| `bronze/raw/{source}/...` | pollers | no (GCS only) | Bytes as served, gzipped |
| `bronze/normalized/{nyiso,eia,weather}/{dataset}/{date}/...jsonl.gz` | pollers | yes | Live normalized records (schemas above) |
| `bronze/raw/nyiso_history/{dataset}/{YYYYMM}01{suffix}_csv.zip` | backfill | no | NYISO monthly zips as served |
| `bronze/history/nyiso/{dataset}/{YYYY}/{YYYYMMDD}{suffix}_{sha16}.csv.gz` | backfill | yes | Each daily CSV inside a monthly zip, as a gzip of the member bytes |
| `bronze/history/eia/balance/EIA930_BALANCE_{YYYY}_{Jan_Jun\|Jul_Dec}_{sha16}.csv.gz` | backfill | yes | EIA-930 bulk BALANCE file as served, gzipped |
| `bronze/history/weather/{kind}/{point_id}_{YYYY}_{sha16}.jsonl.gz` | backfill | yes | Normalized hourly weather; `kind` ∈ `isd` (NOAA observations), `forecast_d1`, `era5` |
| `bronze/raw/weather_isd/{YYYY}/{usaf}-{wban}-{YYYY}_{sha16}.gz` | backfill | no | NOAA ISD-Lite station-year files as served |
| `bronze/raw/weather_history/{kind}/{point_id}_{sha16}.json.gz` | backfill | no | Open-Meteo responses as served |
| `reference/{table}/{YYYYMMDD}_{sha16}.csv` | Cloud SQL export | yes | Reference tables, including the SCD2 columns |
| `exports/{gold_table}/{run_id}/part-*.parquet` | Databricks export task (writes to the Volume) | Volume → GCS | Gold rows for Snowflake |
| `exports/_manifests/{gold_table}/{run_id}.json` | Databricks export task | Volume → GCS | `{table, run_id, rows, min_key, max_key, sums, since_utc}`, for reconciliation; live_alerts also `window_start` (first hour the run recomputed) for the alert deletes |

`{sha16}` is always the first 16 hex characters of the SHA-256 of the uncompressed content. A
changed file therefore gets a new name, and a re-run never overwrites anything.

`volume-sync` copies GCS → Volume for the rows marked "yes" and Volume → GCS for `exports/`. Both
directions are create-only.

## Time conventions

All timestamps are UTC, stored as `TIMESTAMP` in Delta and Snowflake.

| Source | Published stamp | Silver column | Meaning |
|---|---|---|---|
| EIA (API `period`, bulk "UTC Time at End of Hour") | Hour ending | `hour_end_utc` | Demand over `[hour_end_utc − 1 h, hour_end_utc)` |
| NYISO `pal` | Reading time (with EST/EDT) | `interval_utc` | Instant of the 5-min reading |
| NYISO `realtime_zone` / `realtime_gen` | Interval end | `interval_end_utc` | Price for the 5 min ending then |
| NYISO `damlbmp_zone`, `isolf` | Hour beginning, ET | `hour_start_utc` | The hour starting then |
| Open-Meteo / NWS | Instant | `ts_utc` | Instantaneous temperature |

**Hourly Gold tables:**
- They carry **both** `hour_start_utc` and `hour_end_utc` and join on `hour_start_utc`.
- NYISO 5-min load rolls up to the hour of `interval_utc`. RT price rolls up to the hour of `interval_end_utc − 5 min`.
- The temperature for an hour is the value at `hour_end_utc`.

**Local time and DST:**
- Local dates and hours use the BA's IANA time zone from `ref.balancing_authority` (NYISO: `America/New_York`).
- DST fall-back in files without an EST/EDT column: the first occurrence in file order is EDT and the second is EST (the same rule as `ingest/nyiso.py`).

## Silver (Delta, `gridwatch_silver`)

Each Silver table holds one row per natural key, and the latest version wins.

**Revision columns on every Silver table:**

| Column | Meaning |
|---|---|
| `source_file STRING` | Publisher file name |
| `as_of_utc TIMESTAMP` | Fetch time of the version that won |
| `first_seen_utc TIMESTAMP` | When the key was first processed |
| `last_updated_utc TIMESTAMP` | Processing time of the last change |
| `revision_count INT` | Number of value changes after first seen |
| `is_final BOOLEAN` | The row was older than 72 h at processing time. EIA revises for days; NYISO within 24 h |

**MERGE rule:**
1. Dedupe the batch on the key: latest `as_of_utc` first, then highest `row_num`.
2. Update the target only if `source.as_of_utc >= target.as_of_utc` **and** a value column changed.

| Table | Key | Value columns |
|---|---|---|
| `eia_ba_hour` | `ba_code, hour_end_utc` | `demand_mw, forecast_mw DOUBLE`; `demand_imputed_mw, net_generation_mw DOUBLE` (bulk only, otherwise null); `is_region BOOLEAN`; `source STRING` (`bulk`\|`api`) |
| `nyiso_load_5min` | `ptid, interval_utc` | `zone STRING, load_mw DOUBLE`; `is_on_grid BOOLEAN` (minute % 5 = 0 and second = 0) |
| `nyiso_load_forecast_hour` | `zone, hour_start_utc, issue_date` | `load_forecast_mw DOUBLE`. `issue_date DATE` is the ET file date. `zone` uses the pal spelling (`CAPITL` … `N.Y.C.`), plus `NYISO` for the total |
| `nyiso_lbmp_5min` | `ptid, interval_end_utc` | `name STRING`; `level STRING` (`zone`\|`gen`); `lbmp_usd_mwh, mcl_usd_mwh, mcc_usd_mwh DOUBLE`; `is_lookahead BOOLEAN`; `interval_month STRING` (`YYYY-MM`, the partition column) |
| `nyiso_dam_lbmp_hour` | `ptid, hour_start_utc` | `name STRING, lbmp_usd_mwh, mcl_usd_mwh, mcc_usd_mwh DOUBLE` |
| `weather_hour` | `point_id, ts_utc, kind` | `temp_f DOUBLE`; `source STRING` (`noaa_isd`\|`gfs_previous_day1`\|`era5`\|`openmeteo_forecast`\|`nws`). `kind` ∈ `actual` (NOAA ISD-Lite station observations, 2015-07+), `forecast_d1` (Open-Meteo GFS issued the day before, 2023-07+), `era5` (reanalysis, EDA cross-check only; Gold never reads it) |

## Gold (Delta, `gridwatch_gold`)

**Definitions used by every Gold table:**

| Term | Definition |
|---|---|
| Error sign | `error_mw = forecast_mw − demand_mw`. Positive means over-forecast |
| `abs_pct_error` | `\|error_mw\| / demand_mw`. Null if demand ≤ 0 or either side is null |
| `is_outlier` | `abs_pct_error > 0.5` |
| Temperature regimes (°F) | `<20, 20–35, 35–50, 50–65, 65–80, 80–90, ≥90`, as `regime_key` 1–7 |
| Seasons | DJF winter, MAM spring, JJA summer, SON fall, by local date |

| Table | Key | Columns |
|---|---|---|
| `ba_hour` | `ba_code, hour_start_utc` | `hour_end_utc, local_date DATE, local_hour INT, season STRING, demand_mw, forecast_mw, error_mw, abs_pct_error DOUBLE, is_outlier, dq_suspect BOOLEAN, temp_actual_f (NOAA ISD), temp_forecast_f (GFS day-ahead), temp_era5_f (ERA5), temp_error_f (= temp_forecast_f − temp_era5_f) DOUBLE, regime_key INT (from temp_actual_f), revision_count INT, source STRING, updated_utc TIMESTAMP`. Regional totals (`ingest.eia.REGIONS`) are excluded |
| `nyiso_zone_hour` | `zone, hour_start_utc` | `ptid INT, hour_end_utc, local_date, local_hour, season, actual_mw DOUBLE, n_intervals INT, da_forecast_mw DOUBLE` (issued the day before), `error_mw, abs_pct_error, da_lbmp, rt_lbmp_avg, rt_minus_da DOUBLE, updated_utc` |
| `node_price_hour` (Q3, trimmable) | `ptid, hour_start_utc` | `name, hour_end_utc, rt_lbmp_avg, rt_mcc_avg, rt_mcl_avg DOUBLE, n_intervals INT, updated_utc` |
| `ba_error_norm` | `ba_code, month, local_hour, regime_key` | `n_hours INT, p50_abs_pct_error, p90_abs_pct_error DOUBLE, window_start, window_end DATE, updated_utc`. Uses non-outlier history only. Three levels: exact `(month, local_hour, regime_key)`; `local_hour` NULL = all hours of that month and regime; `regime_key` 0 = any weather. Use a level only when `n_hours >= 20`, in that order |
| `ba_quality` | `ba_code` | `n_hours INT, bias_pct DOUBLE`; `dq_suspect BOOLEAN` (\|bias\| > 10 %); `updated_utc` |
| `live_alerts` | `entity_type, entity, hour_start_utc` | `entity_type` ∈ `ba`, `nyiso_zone`; `abs_pct_error, norm_p90, ratio DOUBLE, temp_actual_f DOUBLE, regime_key INT, first_alerted_utc, updated_utc TIMESTAMP`. A row (a flagged hour) when `abs_pct_error > norm_p90` and the hour is not an outlier. The serving layer splits the rows into two tiers: `ratio >= 1.5` is an **alert**, anything below is **elevated** (`app/queries.py` `ALERT_RATIO`, and `SEVERITY` in `DW.V_ALERTS` / `V_LIVE_PANEL`) |

**Stream batch log:** `gridwatch_ops.stream_batches` has one row per `foreachBatch`. Columns:
`stream STRING, batch_id BIGINT, processed_utc TIMESTAMP, rows_in, rows_inserted, rows_updated BIGINT, max_event_utc TIMESTAMP, lag_seconds DOUBLE`.

**Exports (`streaming.pipeline.export_gold`):** incremental. A run exports the rows whose version
column is at or after a cutoff. For Gold tables that column is `updated_utc` and the cutoff is the
start of the Gold refresh. For `stream_batches` it is `processed_utc` and the cutoff is the start of
the stream step. The first `stream_batches` export ships the whole log. Two consequences for
Snowflake:
- Every stream run recomputes every live alert from its window start (48 h back, on the hour) and
  re-stamps `updated_utc` on each one still valid. So from the window start on, an older DW alert
  is one that Gold's MERGE deleted after a revision. `OPS.MERGE_LIVE_ALERTS` deletes it and logs
  `STATUS = 'CLEARED'` in `OPS.LOAD_LOG`. The window start comes from the manifest's
  `window_start` (since Dec 7). Before that the delete used the range of the exported rows, which
  missed an alert cleared before the earliest alert still standing; `tools/clear_stale_alerts.py`
  removed the one it left (AZPS, 2026-11-25 16:00 UTC).
- A later run may revise a key that an earlier run exported. Reconciliation counts such a key at the
  earlier run's staged value (`dw_range_sum`). `dw_range_revised_later` proves that the DW version
  of each such key is newer or equal.

## Snowflake star (`GRIDWATCH.DW`)

**Key rules:**
- Surrogate keys are `NUMBER` identities. Natural keys are kept as columns too.
- SCD2 dims have `VALID_FROM TIMESTAMP_NTZ` and `VALID_TO TIMESTAMP_NTZ` (`9999-12-31` while open), plus `IS_CURRENT BOOLEAN`.
- Facts join a dim version with `VALID_FROM <= HOUR_START_UTC < VALID_TO`.
- `DIM_BA.IS_LATEST` marks the newest version of each `BA_CODE` (exactly one per code). For an active BA it is the current version. For a retired BA, which has no `IS_CURRENT` row, it is the last closed version. Queries that label facts by `BA_CODE` join on `IS_LATEST`, so retired BAs keep their name and region. `OPS.LOAD_REFERENCE()` recomputes it.

| Table | Grain / key | Columns (beyond keys) |
|---|---|---|
| `DIM_BA` (SCD2) | `BA_SK`; natural `BA_CODE` | `BA_NAME, REGION_CODE, TIME_ZONE, PUBLISHES_FORECAST, IS_REGION, IS_LATEST` |
| `DIM_NYISO_ZONE` (SCD2) | `ZONE_SK`; natural `PTID` | `ZONE_NAME, ISOLF_NAME` |
| `DIM_PRICE_NODE` (SCD2) | `NODE_SK`; natural `PTID` | `NODE_NAME, LEVEL, FIRST_SEEN_UTC, LAST_SEEN_UTC` |
| `DIM_WEATHER_POINT` (SCD1) | `POINT_SK`; natural `POINT_ID` | `PLACE_NAME, STATE, LAT, LON, CENSUS_GEOID` |
| `BRIDGE_BA_WEATHER` (SCD2) | `BA_SK, POINT_SK, VALID_FROM` | `POPULATION, WEIGHT, CENSUS_VINTAGE` |
| `DIM_DATE` | `DATE_KEY` (`YYYYMMDD`) | `DATE, YEAR, MONTH, DAY, DOW, IS_WEEKEND, SEASON, IS_US_HOLIDAY` |
| `DIM_HOUR` | `HOUR_KEY` 0–23 | `IS_PEAK` (HE 8–23 on weekdays, per NERC), `DAYPART` |
| `DIM_TEMP_REGIME` | `REGIME_KEY` 1–7 | `LABEL, LOW_F, HIGH_F` |
| `FACT_BA_HOUR` | `BA_SK, HOUR_START_UTC` | `DATE_KEY, HOUR_KEY` (local), `REGIME_KEY, HOUR_END_UTC`, all `ba_hour` measures |
| `FACT_NYISO_ZONE_HOUR` | `ZONE_SK, HOUR_START_UTC` | `DATE_KEY, HOUR_KEY, REGIME_KEY`, all `nyiso_zone_hour` measures |
| `FACT_NODE_PRICE_HOUR` (Q3 trim) | `NODE_SK, HOUR_START_UTC` | `DATE_KEY, HOUR_KEY`, the `node_price_hour` measures |
| `FACT_LIVE_ALERT` | `ENTITY_TYPE, ENTITY, HOUR_START_UTC` | The `live_alerts` columns |
| `FACT_STREAM_BATCH` | `STREAM, BATCH_ID` | The `stream_batches` columns |
| `GRIDWATCH.OPS.LOAD_LOG` | One row per file loaded | `TABLE_NAME, RUN_ID, FILE_NAME, ROWS_LOADED, ROWS_MERGED, LOADED_AT` |
| `GRIDWATCH.OPS.RECONCILIATION` | One row per check | `CHECK_NAME, RUN_ID, SOURCE_VALUE, WAREHOUSE_VALUE, DIFF, PASSED, CHECKED_AT` |

**Loads:**
1. `COPY INTO STAGE.<GOLD_TABLE>` from the `exports/` stage. Snowflake's load history makes a repeated copy a no-op.
2. `MERGE` into `DW` on the natural key, so the load is re-runnable.

Reference dims load from the `reference/` CSVs, which already carry the SCD2 versions from Cloud SQL.

## Cloud SQL reference schema (`ref`)

This is the OLTP source, and SCD2 history is kept inside it.

| Table | Key | Columns |
|---|---|---|
| `balancing_authority` | `ba_code, valid_from` | `ba_name, region_code, time_zone, publishes_forecast, is_region, valid_to, is_current, source` |
| `nyiso_zone` | `ptid, valid_from` | `zone_name, isolf_name, valid_to, is_current` |
| `price_node` | `ptid, valid_from` | `node_name, level, valid_to, is_current` |
| `weather_point` | `point_id` | `place_name, state, lat, lon, census_geoid` |
| `ba_weather_weight` | `ba_code, point_id, valid_from` | `population, weight, census_vintage, valid_to, is_current`. Weights per BA sum to 1 |

All changes go through `ref.upsert_*` functions:
- When an attribute changed, the function closes the current row (`valid_to = now()`, `is_current = false`) and inserts the new version.
- When nothing changed, it does nothing, so re-running a seed is a no-op.
