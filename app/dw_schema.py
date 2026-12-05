"""The Snowflake star (GRIDWATCH.DW) as the app sees it, and the metric definitions.

Hand-copied from docs/interfaces.md ("Snowflake star (GRIDWATCH.DW)" and the Gold definitions) and
aligned with the DDL in models/snowflake/02_dims.sql and 03_facts.sql (facts keep their natural
keys BA_CODE / ZONE / PTID next to the surrogate keys; dims have an unknown member with SK = -1).
Load-metadata columns (RUN_ID, LOAD_ID, LOADED_AT, SOURCE_FILE, ...) are left out on purpose: the
app never reads them. Three users:
- tests/test_app.py checks that every SQL file only references these tables and columns, and
  that every column listed here exists in the models/snowflake DDL, so a contract change breaks
  a test instead of the live demo;
- the MCP server returns METRICS from `explain_metric` and TABLES from its instructions;
- demo_data.py builds its synthetic tables with exactly these columns.
"""

from __future__ import annotations

DATABASE = "GRIDWATCH"

_SCD2 = ("VALID_FROM", "VALID_TO", "IS_CURRENT")

# table (schema-qualified) -> columns. Upper case, as Snowflake stores unquoted identifiers.
TABLES: dict[str, tuple[str, ...]] = {
    "DW.DIM_BA": (
        "BA_SK",
        "BA_CODE",
        "BA_NAME",
        "REGION_CODE",
        "TIME_ZONE",
        "PUBLISHES_FORECAST",
        "IS_REGION",
        *_SCD2,
        "IS_LATEST",  # newest version per BA_CODE, also for a retired BA (no IS_CURRENT row)
    ),
    "DW.DIM_NYISO_ZONE": ("ZONE_SK", "PTID", "ZONE_NAME", "ISOLF_NAME", *_SCD2),
    "DW.DIM_PRICE_NODE": (
        "NODE_SK",
        "PTID",
        "NODE_NAME",
        "LEVEL",
        "FIRST_SEEN_UTC",
        "LAST_SEEN_UTC",
        *_SCD2,
    ),
    "DW.DIM_WEATHER_POINT": (
        "POINT_SK",
        "POINT_ID",
        "PLACE_NAME",
        "STATE",
        "LAT",
        "LON",
        "CENSUS_GEOID",
    ),
    "DW.BRIDGE_BA_WEATHER": (
        "BA_SK",
        "POINT_SK",
        "BA_CODE",
        "POINT_ID",
        "POPULATION",
        "WEIGHT",
        "CENSUS_VINTAGE",
        *_SCD2,
    ),
    "DW.DIM_DATE": (
        "DATE_KEY",
        "DATE",
        "YEAR",
        "MONTH",
        "DAY",
        "DOW",  # ISO: 1 = Monday ... 7 = Sunday
        "IS_WEEKEND",
        "SEASON",
        "IS_US_HOLIDAY",
        "HOLIDAY_NAME",
    ),
    "DW.DIM_HOUR": ("HOUR_KEY", "HOUR_ENDING", "IS_PEAK", "DAYPART"),
    "DW.DIM_TEMP_REGIME": ("REGIME_KEY", "LABEL", "LOW_F", "HIGH_F"),
    "DW.FACT_BA_HOUR": (
        "BA_SK",
        "BA_CODE",
        "HOUR_START_UTC",
        "DATE_KEY",
        "HOUR_KEY",
        "REGIME_KEY",
        "HOUR_END_UTC",
        "LOCAL_DATE",
        "LOCAL_HOUR",
        "SEASON",
        "DEMAND_MW",
        "FORECAST_MW",
        "ERROR_MW",
        "ABS_PCT_ERROR",
        "IS_OUTLIER",
        "DQ_SUSPECT",
        "TEMP_ACTUAL_F",
        "TEMP_FORECAST_F",
        "TEMP_ERA5_F",
        "TEMP_ERROR_F",
        "REVISION_COUNT",
        "SOURCE",
        "UPDATED_UTC",
    ),
    "DW.FACT_NYISO_ZONE_HOUR": (
        "ZONE_SK",
        "ZONE",
        "HOUR_START_UTC",
        "DATE_KEY",
        "HOUR_KEY",
        "REGIME_KEY",
        "PTID",
        "HOUR_END_UTC",
        "LOCAL_DATE",
        "LOCAL_HOUR",
        "SEASON",
        "ACTUAL_MW",
        "N_INTERVALS",
        "DA_FORECAST_MW",
        "ERROR_MW",
        "ABS_PCT_ERROR",
        "DA_LBMP",
        "RT_LBMP_AVG",
        "RT_MINUS_DA",
        "UPDATED_UTC",
    ),
    "DW.FACT_NODE_PRICE_HOUR": (
        "NODE_SK",
        "PTID",
        "HOUR_START_UTC",
        "DATE_KEY",
        "HOUR_KEY",
        "NAME",
        "HOUR_END_UTC",
        "RT_LBMP_AVG",
        "RT_MCC_AVG",
        "RT_MCL_AVG",
        "N_INTERVALS",
        "UPDATED_UTC",
    ),
    "DW.FACT_LIVE_ALERT": (
        "ENTITY_TYPE",
        "ENTITY",
        "HOUR_START_UTC",
        "ABS_PCT_ERROR",
        "NORM_P90",
        "RATIO",
        "TEMP_ACTUAL_F",
        "REGIME_KEY",
        "FIRST_ALERTED_UTC",
        "UPDATED_UTC",
    ),
    "DW.FACT_STREAM_BATCH": (
        "STREAM",
        "BATCH_ID",
        "PROCESSED_UTC",
        "ROWS_IN",
        "ROWS_INSERTED",
        "ROWS_UPDATED",
        "MAX_EVENT_UTC",
        "LAG_SECONDS",
    ),
    "DW.BA_ERROR_NORM": (
        "BA_CODE",
        "MONTH",
        "LOCAL_HOUR",  # NULL = fallback row for (BA, month, regime)
        "REGIME_KEY",
        "N_HOURS",
        "P50_ABS_PCT_ERROR",
        "P90_ABS_PCT_ERROR",
        "WINDOW_START",
        "WINDOW_END",
        "UPDATED_UTC",
    ),
    "DW.BA_QUALITY": ("BA_CODE", "N_HOURS", "BIAS_PCT", "DQ_SUSPECT", "UPDATED_UTC"),
    "OPS.LOAD_LOG": (
        "TABLE_NAME",
        "RUN_ID",
        "FILE_NAME",
        "ROWS_LOADED",
        "ROWS_MERGED",
        "LOADED_AT",
    ),
    "OPS.RECONCILIATION": (
        "CHECK_NAME",
        "RUN_ID",
        "SOURCE_VALUE",
        "WAREHOUSE_VALUE",
        "DIFF",
        "PASSED",
        "CHECKED_AT",
    ),
}

GRAIN: dict[str, str] = {
    "DW.DIM_BA": (
        "one VERSION of a BA (SCD2); IS_CURRENT = the version valid today (a retired BA has none); "
        "IS_LATEST = the newest version, exactly one per BA_CODE, use it to label facts by "
        "BA_CODE; BA_SK -1 = unknown member"
    ),
    "DW.DIM_NYISO_ZONE": "one version of a NYISO load zone (SCD2), natural key PTID",
    "DW.DIM_PRICE_NODE": "one version of a NYISO price node (zone or generator, SCD2)",
    "DW.DIM_WEATHER_POINT": "one weather point (a Census place with lat/lon)",
    "DW.BRIDGE_BA_WEATHER": "one BA x weather point weight version (weights per BA sum to 1)",
    "DW.DIM_DATE": "one local calendar date (DATE_KEY = YYYYMMDD)",
    "DW.DIM_HOUR": "one local hour of day 0-23",
    "DW.DIM_TEMP_REGIME": "one temperature band, REGIME_KEY 1-7",
    "DW.FACT_BA_HOUR": "one BA x one UTC hour (EIA-930 demand vs day-ahead forecast + weather)",
    "DW.FACT_NYISO_ZONE_HOUR": "one NYISO zone x one UTC hour (load, DA forecast, DA/RT price)",
    "DW.FACT_NODE_PRICE_HOUR": "one NYISO price node x one UTC hour (RT price averages)",
    "DW.FACT_LIVE_ALERT": (
        "one flagged (entity, hour): error above that entity's p90 norm. Severity: RATIO >= 1.5"
        " is an 'alert', below that 'elevated'"
    ),
    "DW.FACT_STREAM_BATCH": "one Structured Streaming micro-batch (rows, lag)",
    "DW.BA_ERROR_NORM": (
        "one BA x month x local hour x regime p90/p50 error norm (LOCAL_HOUR NULL = fallback)"
    ),
    "DW.BA_QUALITY": "one BA: overall bias and the dq_suspect flag",
    "OPS.LOAD_LOG": "one file loaded into the warehouse",
    "OPS.RECONCILIATION": "one source-vs-warehouse reconciliation check result",
}

# Temperature regimes (deg F), identical to lake/contracts.py TEMP_REGIMES (test checks it).
TEMP_REGIMES = (
    (1, "<20F", None, 20.0),
    (2, "20-35F", 20.0, 35.0),
    (3, "35-50F", 35.0, 50.0),
    (4, "50-65F", 50.0, 65.0),
    (5, "65-80F", 65.0, 80.0),
    (6, "80-90F", 80.0, 90.0),
    (7, ">=90F", 90.0, None),
)
SEASONS = ("winter", "spring", "summer", "fall")
OUTLIER_ABS_PCT = 0.5
NORM_MIN_HOURS = 20
# EIA regional totals; FACT_BA_HOUR excludes them, the app also filters DIM_BA.IS_REGION.
REGIONS = (
    "US48",
    "CAL",
    "CAR",
    "CENT",
    "FLA",
    "MIDA",
    "MIDW",
    "NE",
    "NW",
    "NY",
    "SE",
    "SW",
    "TEN",
    "TEX",
)

METRICS: dict[str, str] = {
    "error_mw": (
        "error_mw = forecast_mw - demand_mw (MW). Positive = the day-ahead forecast was too high "
        "(over-forecast); negative = under-forecast, the BA had to find extra power in real time."
    ),
    "abs_pct_error": (
        "abs_pct_error = |error_mw| / demand_mw, a fraction (0.05 = 5 %). Null when demand <= 0 or "
        "either side is missing. The app's 'APE'; its mean over hours is the MAPE."
    ),
    "is_outlier": (
        "is_outlier = abs_pct_error > 0.5. Such hours are reporting glitches more often than real "
        "misses, so they are excluded from rankings, norms and alerts (but counted in data checks)."
    ),
    "dq_suspect": (
        "dq_suspect: a BA whose persistent bias |sum(error)/sum(demand)| > 10 % over its history. "
        "Forecast and demand then describe different footprints or reporting is broken, so the BA "
        "is kept out of the Q1 ranking. Week 8: FMPP, FPC, GVL, PSCO, PSEI, WACM."
    ),
    "bias_pct": ("bias_pct = sum(error_mw) / sum(demand_mw). Positive = systematic over-forecast."),
    "temp_error_f": (
        "Temperature forecast error in deg F: temp_forecast_f - temp_era5_f (day-1 GFS forecast "
        "vs ERA5 reanalysis, both gridded and population-weighted over the BA's weather points), "
        "so a positive value means the forecast was too warm. Grid vs grid on purpose: "
        "temp_actual_f (NOAA ISD stations) would add a station-vs-grid offset. Data from 2021 on."
    ),
    "regime_key": (
        "Temperature regime of the hour from temp_actual_f (NOAA ISD stations, deg F): 1 <20, "
        "2 20-35, 3 35-50, 4 50-65, 5 65-80, 6 80-90, 7 >=90. 'Similar weather' means the same "
        "regime."
    ),
    "season": "Season of the BA's local date: DJF winter, MAM spring, JJA summer, SON fall.",
    "norm_p90": (
        "The BA's historical norm: p90 of abs_pct_error for the same BA x calendar month x local "
        "hour x temperature regime, non-outlier history only. Fewer than 20 hours in that cell -> "
        "fall back to BA x month x regime. An hour without a temperature (every live hour, as "
        "there is no live weather feed) uses the all-weather level (regime 0) for its month and "
        "hour. A 'miss hour' is an hour above its norm_p90."
    ),
    "live_alert": (
        "An alert (FACT_LIVE_ALERT) fires when an hour's abs_pct_error > norm_p90 and the hour is "
        "not an outlier. ratio = abs_pct_error / norm_p90 (>1 = worse than 9 hours in 10)."
    ),
    "rt_minus_da": (
        "NYISO zone price gap in $/MWh: hourly mean of the 5-minute real-time LBMP minus the "
        "day-ahead LBMP for that hour. Positive = real-time power was dearer than planned."
    ),
    "miss_cost_usd": (
        "Approximate cost of a miss hour in dollars: |error_mw| x |rt_minus_da| x 1 h, i.e. the "
        "mis-forecast energy re-priced at the real-time vs day-ahead gap. An indicator, not a "
        "settlement amount."
    ),
    "hour_start_utc": (
        "All facts are keyed by the UTC hour start; hour_end_utc = start + 1 h. EIA publishes "
        "hour-ending stamps, NYISO day-ahead files hour-beginning; Gold aligns both to the start."
    ),
}
