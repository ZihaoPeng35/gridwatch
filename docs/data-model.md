# GridWatch data model (Week 8 draft)

Status: **draft for the Week 8 check-in.** Stage 3 (Wenyu) owns the final model; changes are
agreed in `docs/interfaces.md`. Numbers below come from `docs/evidence/week8/summary.json`.

## Layers

| Layer | Where | Role |
|---|---|---|
| Landing / Bronze | GCS + Databricks Volume → Delta | Files exactly as fetched, content-hash named, every revision kept |
| OLTP reference | Cloud SQL (PostgreSQL) | Normalized reference data with SCD2: BAs, NYISO zones and nodes, weather points, BA↔weather weights |
| Silver | Databricks Delta | One row per natural key, latest revision wins (MERGE), UTC everywhere |
| Gold | Databricks Delta | Hourly forecast error, rolling norms, alert thresholds |
| Warehouse | Snowflake star schema | Facts + conformed dimensions for Streamlit and Claude over MCP |

## Silver (natural keys)

| Table | Grain / key | Source |
|---|---|---|
| `silver.eia_ba_hour` | `(ba_code, hour_end_utc)` | EIA-930 bulk + API v2 (D, DF) |
| `silver.nyiso_load_5min` | `(zone_ptid, interval_utc)` on the 5-min grid | `pal` |
| `silver.nyiso_load_forecast_hour` | `(zone, hour_utc, issue_date)` | `isolf` |
| `silver.nyiso_lbmp_5min` | `(ptid, interval_utc)` | `realtime_zone`, `realtime_gen` |
| `silver.nyiso_dam_lbmp_hour` | `(ptid, hour_utc)` | `damlbmp_zone` |
| `silver.weather_hour` | `(point_id, hour_utc, kind)` kind ∈ actual, forecast_day1 | Open-Meteo, NWS |

Revision columns on every Silver table: `first_seen_utc`, `last_updated_utc`, `revision_count`, `is_final`.

## Star schema (Snowflake)

### Facts

| Fact | Grain | Measures | Answers |
|---|---|---|---|
| `FACT_BA_HOUR` | one BA × one hour (UTC hour-ending, as EIA publishes) | demand_mw, forecast_mw, error_mw, abs_pct_error, is_imputed, temp_actual_f, temp_forecast_f, temp_error_f (population-weighted), revision_count | Q1, Q2 |
| `FACT_NYISO_ZONE_HOUR` | one NYISO zone × one hour | actual_mw (mean of on-grid 5-min), da_forecast_mw, da_lbmp, rt_lbmp_avg, rt_minus_da | Q1 (NY detail), Q3 zone, Q4 |
| `FACT_NODE_PRICE_5MIN` | one price node × one 5-min interval | rt_lbmp, losses, congestion | Q3 nodal (the ~1B-row volume path) |
| `FACT_STREAM_RUN` | one poller run × dataset × file date | records, bytes, lag_seconds, status | Pipeline evidence, reconciliation |

Why **BA × hour**: it is the finest grain at which both demand and the day-ahead forecast exist
in EIA-930, and weather joins at the hour. Size: ~60 BAs × 11 years × 8,760 h ≈ 6 M rows.

### Dimensions

| Dimension | Key | SCD | Why history matters |
|---|---|---|---|
| `DIM_BA` | `ba_sk` (natural `ba_code`) | **SCD2** | BAs change region, footprint and whether they publish a forecast; FPC/PSEI-style reporting changes must not rewrite history |
| `DIM_NYISO_ZONE` | `zone_sk` (natural `ptid`) | SCD2 | rare, but names/PTIDs do change |
| `DIM_PRICE_NODE` | `node_sk` (natural `ptid`) | **SCD2** | generator nodes are added and retired over 2005–2026 (748 generator nodes today) |
| `BRIDGE_BA_WEATHER` | `(ba_sk, point_sk, valid_from)` | **SCD2** | population weights change with each Census estimate |
| `DIM_WEATHER_POINT` | `point_sk` | SCD1 | fixed lat/lon |
| `DIM_DATE` | `date_key` | static | season, weekday, holiday |
| `DIM_HOUR` | `hour_key` | static | hour of day (local and UTC), peak/off-peak |
| `DIM_TEMP_REGIME` | `regime_key` | static | temperature bands (e.g. <20 °F … >90 °F) for "similar weather" |

Facts join to the SCD2 version valid at the fact's hour (`valid_from <= hour < valid_to`).

### Q4 live alert rule

`GOLD.ERROR_NORM` = p90 of |error %| by BA (or zone) × month × hour × temp regime, from history.
Live: when the current hour's |forecast − actual| / actual exceeds that norm → alert.

## Data-quality rules found in Week 8 EDA

1. EIA cells: ~12.6% of demand and forecast values are blank → keep nulls, never impute silently
   (EIA's own imputed columns are carried separately as `is_imputed`).
2. Forecast vs demand off by more than 50% in a single hour (12,319 of 635K pairs) → outlier, excluded
   from error metrics, counted in EDA.
3. Persistent |bias| > 10% over the window → BA flagged `dq_suspect` (FMPP, FPC, GVL, PSCO, PSEI,
   WACM), kept out of the Q1 ranking: forecast and demand describe different footprints or
   reporting is broken.
4. NYISO `pal`: ~292 timestamps per day = 288 on-grid 5-min intervals + a few off-grid readings
   (e.g. 07:05:09). Silver keeps on-grid intervals for the 5-min fact.
5. DST end (Nov 1): `pal` has 300 timestamps with the 1 AM hour repeated as EDT then EST; resolved to
   distinct UTC instants, 0 duplicate keys.
