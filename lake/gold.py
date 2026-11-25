"""Gold builders as Spark SQL text, shared by the live stream and the history batch.

Each `*_select` returns a SELECT producing exactly the columns of the Gold spec in
lake.contracts.GOLD, restricted to a time window `[start, end)` given as SQL expressions
(e.g. "current_timestamp() - INTERVAL 72 HOURS"). The stream refreshes a recent window every
run; the batch passes the whole history. Same SQL, same numbers.

Reference data (BA time zones, population weights) comes from `gridwatch_silver.ref_*`
tables, loaded from the Cloud SQL CSV exports (see `reference_tables`).

Conventions (docs/interfaces.md): hourly rows join on `hour_start_utc`; error = forecast -
actual; abs_pct_error = |error| / actual; outlier > 50 %; the temperature for an hour is the
population-weighted value at `hour_end_utc`; local fields use the BA's IANA time zone.

Temperatures: `temp_actual_f` = NOAA ISD station observations (drives the regime used by Q1 and
Q4); `temp_error_f` = day-ahead forecast - ERA5, both gridded, so Q2 measures forecast error and
not the station-versus-grid offset (urban heat, elevation, coast) between two kinds of data.

Norm levels in `ba_error_norm` (Q4 "historical norm for similar weather"):
  (month, local_hour, regime_key)   exact, used when n_hours >= NORM_MIN_HOURS
  (month, local_hour NULL, regime)  all hours of that month and weather regime
  (month, local_hour, regime = 0)   that month and hour in any weather (no temperature)
"""

from __future__ import annotations

from ingest.eia import REGIONS
from lake.contracts import (
    CATALOG,
    DQ_BIAS_PCT,
    NORM_MIN_HOURS,
    OUTLIER_ABS_PCT,
    SCHEMA_PREFIX,
    regime_sql,
    schema,
    season_sql,
)

REF_TABLES = (
    "balancing_authority",
    "nyiso_zone",
    "price_node",
    "weather_point",
    "ba_weather_weight",
)
NY_TZ = "America/New_York"
OPEN_END = "TIMESTAMP '9999-12-31 00:00:00'"


class Names:
    def __init__(self, catalog: str = CATALOG, prefix: str = SCHEMA_PREFIX) -> None:
        self.silver = schema("silver", catalog, prefix)
        self.gold = schema("gold", catalog, prefix)

    def s(self, table: str) -> str:
        return f"{self.silver}.{table}"

    def g(self, table: str) -> str:
        return f"{self.gold}.{table}"

    def ref(self, table: str) -> str:
        return f"{self.silver}.ref_{table}"


def _regions_list() -> str:
    return ", ".join(f"'{r}'" for r in sorted(REGIONS))


def _abs_pct(forecast: str, actual: str) -> str:
    return (
        f"CASE WHEN {actual} > 0 AND {forecast} IS NOT NULL "
        f"THEN abs({forecast} - {actual}) / {actual} END"
    )


def ba_temperature_cte(n: Names, start: str, end: str) -> str:
    """Population-weighted BA temperature per hour instant and kind (actual / forecast_d1).

    Weights are renormalized over the points that have a value, so a missing station does not
    drag the average toward zero. The SCD2 weight version valid at the hour is used.
    """
    return f"""ba_temp AS (
  SELECT w.ba_code, h.ts_utc, h.kind,
         sum(w.weight * h.temp_f) / sum(w.weight) AS temp_f
  FROM {n.s("weather_hour")} h
  JOIN {n.ref("ba_weather_weight")} w
    ON w.point_id = h.point_id
   AND h.ts_utc >= w.valid_from AND h.ts_utc < coalesce(w.valid_to, {OPEN_END})
  WHERE h.temp_f IS NOT NULL AND h.ts_utc >= {start} AND h.ts_utc <= {end}
  GROUP BY w.ba_code, h.ts_utc, h.kind
)"""


def ba_hour_select(n: Names, start: str, end: str) -> str:
    """gold.ba_hour for hour_start_utc in [start, end). Regional totals are excluded."""
    season = season_sql("local_date")
    regime = regime_sql("temp_actual_f")
    return f"""WITH {ba_temperature_cte(n, start, f"({end}) + INTERVAL 1 HOUR")},
ba_tz AS (
  SELECT ba_code, time_zone, valid_from, coalesce(valid_to, {OPEN_END}) AS valid_to
  FROM {n.ref("balancing_authority")}
),
base AS (
  SELECT e.ba_code,
         e.hour_end_utc - INTERVAL 1 HOUR AS hour_start_utc,
         e.hour_end_utc,
         coalesce(z.time_zone, 'UTC') AS tz,
         e.demand_mw, e.forecast_mw, e.revision_count, e.source
  FROM {n.s("eia_ba_hour")} e
  LEFT JOIN ba_tz z
    ON z.ba_code = e.ba_code AND e.hour_end_utc > z.valid_from AND e.hour_end_utc <= z.valid_to
  WHERE NOT coalesce(e.is_region, false) AND e.ba_code NOT IN ({_regions_list()})
    AND e.hour_end_utc - INTERVAL 1 HOUR >= {start} AND e.hour_end_utc - INTERVAL 1 HOUR < {end}
),
measured AS (
  SELECT b.*,
         to_date(from_utc_timestamp(b.hour_start_utc, b.tz)) AS local_date,
         hour(from_utc_timestamp(b.hour_start_utc, b.tz)) AS local_hour,
         b.forecast_mw - b.demand_mw AS error_mw,
         {_abs_pct("b.forecast_mw", "b.demand_mw")} AS abs_pct_error,
         ta.temp_f AS temp_actual_f,
         tf.temp_f AS temp_forecast_f,
         te.temp_f AS temp_era5_f
  FROM base b
  LEFT JOIN ba_temp ta ON ta.ba_code = b.ba_code AND ta.ts_utc = b.hour_end_utc
                      AND ta.kind = 'actual'
  LEFT JOIN ba_temp tf ON tf.ba_code = b.ba_code AND tf.ts_utc = b.hour_end_utc
                      AND tf.kind = 'forecast_d1'
  LEFT JOIN ba_temp te ON te.ba_code = b.ba_code AND te.ts_utc = b.hour_end_utc
                      AND te.kind = 'era5'
)
SELECT m.ba_code, m.hour_start_utc, m.hour_end_utc, m.local_date, m.local_hour,
       {season} AS season,
       m.demand_mw, m.forecast_mw, m.error_mw, m.abs_pct_error,
       coalesce(m.abs_pct_error > {OUTLIER_ABS_PCT}, false) AS is_outlier,
       coalesce(q.dq_suspect, false) AS dq_suspect,
       m.temp_actual_f, m.temp_forecast_f, m.temp_era5_f,
       m.temp_forecast_f - m.temp_era5_f AS temp_error_f,
       {regime} AS regime_key,
       m.revision_count, m.source, current_timestamp() AS updated_utc
FROM measured m
LEFT JOIN {n.g("ba_quality")} q ON q.ba_code = m.ba_code"""


def nyiso_zone_hour_select(n: Names, start: str, end: str) -> str:
    """gold.nyiso_zone_hour for hour_start_utc in [start, end), plus a NYISO system row."""
    season = season_sql("local_date")
    return f"""WITH load AS (
  SELECT zone, max(ptid) AS ptid, date_trunc('HOUR', interval_utc) AS hour_start_utc,
         avg(load_mw) AS actual_mw, count(load_mw) AS n_intervals
  FROM {n.s("nyiso_load_5min")}
  WHERE is_on_grid AND interval_utc >= {start} AND interval_utc < {end}
  GROUP BY zone, date_trunc('HOUR', interval_utc)
),
load_all AS (
  SELECT * FROM load
  UNION ALL
  SELECT 'NYISO' AS zone, CAST(NULL AS INT) AS ptid, hour_start_utc,
         sum(actual_mw) AS actual_mw, CAST(min(n_intervals) AS BIGINT) AS n_intervals
  FROM load GROUP BY hour_start_utc HAVING count(*) = 11
),
fc AS (
  SELECT zone, hour_start_utc, load_forecast_mw
  FROM {n.s("nyiso_load_forecast_hour")}
  WHERE hour_start_utc >= {start} AND hour_start_utc < {end}
    AND issue_date = date_sub(to_date(from_utc_timestamp(hour_start_utc, '{NY_TZ}')), 1)
),
dam AS (
  SELECT ptid, hour_start_utc, lbmp_usd_mwh AS da_lbmp
  FROM {n.s("nyiso_dam_lbmp_hour")}
  WHERE hour_start_utc >= {start} AND hour_start_utc < {end}
),
rt AS (
  SELECT ptid, date_trunc('HOUR', interval_end_utc - INTERVAL 5 MINUTES) AS hour_start_utc,
         avg(lbmp_usd_mwh) AS rt_lbmp_avg
  FROM {n.s("nyiso_lbmp_5min")}
  WHERE level = 'zone' AND NOT coalesce(is_lookahead, false)
    AND interval_end_utc > {start} AND interval_end_utc <= ({end}) + INTERVAL 5 MINUTES
  GROUP BY ptid, date_trunc('HOUR', interval_end_utc - INTERVAL 5 MINUTES)
),
joined AS (
  SELECT l.zone, l.ptid, l.hour_start_utc, l.hour_start_utc + INTERVAL 1 HOUR AS hour_end_utc,
         to_date(from_utc_timestamp(l.hour_start_utc, '{NY_TZ}')) AS local_date,
         hour(from_utc_timestamp(l.hour_start_utc, '{NY_TZ}')) AS local_hour,
         l.actual_mw, CAST(l.n_intervals AS INT) AS n_intervals,
         f.load_forecast_mw AS da_forecast_mw, d.da_lbmp, r.rt_lbmp_avg
  FROM load_all l
  LEFT JOIN fc f ON f.zone = l.zone AND f.hour_start_utc = l.hour_start_utc
  LEFT JOIN dam d ON d.ptid = l.ptid AND d.hour_start_utc = l.hour_start_utc
  LEFT JOIN rt r ON r.ptid = l.ptid AND r.hour_start_utc = l.hour_start_utc
)
SELECT zone, hour_start_utc, ptid, hour_end_utc, local_date, local_hour, {season} AS season,
       actual_mw, n_intervals, da_forecast_mw,
       da_forecast_mw - actual_mw AS error_mw,
       {_abs_pct("da_forecast_mw", "actual_mw")} AS abs_pct_error,
       da_lbmp, rt_lbmp_avg, rt_lbmp_avg - da_lbmp AS rt_minus_da,
       current_timestamp() AS updated_utc
FROM joined"""


def node_price_hour_select(n: Names, start: str, end: str) -> str:
    hour = "date_trunc('HOUR', interval_end_utc - INTERVAL 5 MINUTES)"
    return f"""SELECT ptid, {hour} AS hour_start_utc,
       max(name) AS name,
       {hour} + INTERVAL 1 HOUR AS hour_end_utc,
       avg(lbmp_usd_mwh) AS rt_lbmp_avg, avg(mcc_usd_mwh) AS rt_mcc_avg,
       avg(mcl_usd_mwh) AS rt_mcl_avg, CAST(count(*) AS INT) AS n_intervals,
       current_timestamp() AS updated_utc
FROM {n.s("nyiso_lbmp_5min")}
WHERE level = 'gen' AND NOT coalesce(is_lookahead, false)
  AND interval_end_utc > {start} AND interval_end_utc <= ({end}) + INTERVAL 5 MINUTES
GROUP BY ptid, {hour}"""


def ba_quality_select(n: Names, days: int = 365) -> str:
    """Persistent bias over the last `days` of data -> dq_suspect (forecast and demand
    describe different footprints, or reporting is broken)."""
    return f"""WITH bounds AS (SELECT max(hour_end_utc) AS hi FROM {n.s("eia_ba_hour")}),
h AS (
  SELECT e.ba_code, e.demand_mw, e.forecast_mw
  FROM {n.s("eia_ba_hour")} e CROSS JOIN bounds b
  WHERE e.hour_end_utc > b.hi - INTERVAL {days} DAYS
    AND NOT coalesce(e.is_region, false) AND e.ba_code NOT IN ({_regions_list()})
    AND e.demand_mw > 0 AND e.forecast_mw IS NOT NULL
    AND abs(e.forecast_mw - e.demand_mw) / e.demand_mw <= {OUTLIER_ABS_PCT}
)
SELECT ba_code, CAST(count(*) AS INT) AS n_hours,
       (sum(forecast_mw) - sum(demand_mw)) / sum(demand_mw) AS bias_pct,
       abs((sum(forecast_mw) - sum(demand_mw)) / sum(demand_mw)) > {DQ_BIAS_PCT} AS dq_suspect,
       current_timestamp() AS updated_utc
FROM h GROUP BY ba_code"""


def ba_error_norm_select(n: Names, history_end: str) -> str:
    """p50/p90 of abs_pct_error from non-outlier history before `history_end`, at the three
    norm levels described in the module docstring."""
    src = f"""SELECT ba_code, month(local_date) AS month, local_hour,
         coalesce(regime_key, 0) AS regime_key, abs_pct_error, local_date
  FROM {n.g("ba_hour")}
  WHERE NOT is_outlier AND abs_pct_error IS NOT NULL AND hour_start_utc < {history_end}"""
    agg = """CAST(count(*) AS INT) AS n_hours,
       percentile_approx(abs_pct_error, 0.5) AS p50_abs_pct_error,
       percentile_approx(abs_pct_error, 0.9) AS p90_abs_pct_error,
       min(local_date) AS window_start, max(local_date) AS window_end,
       current_timestamp() AS updated_utc"""
    return f"""WITH src AS ({src})
SELECT ba_code, month, local_hour, regime_key, {agg}
FROM src WHERE regime_key > 0 GROUP BY ba_code, month, local_hour, regime_key
UNION ALL
SELECT ba_code, month, CAST(NULL AS INT) AS local_hour, regime_key, {agg}
FROM src WHERE regime_key > 0 GROUP BY ba_code, month, regime_key
UNION ALL
SELECT ba_code, month, local_hour, 0 AS regime_key, {agg}
FROM src GROUP BY ba_code, month, local_hour"""


def live_alerts_select(n: Names, start: str) -> str:
    """All live hours since `start` with their norm and an is_alert flag (the MERGE inserts
    new alerts, updates existing ones and deletes alerts a revision has cleared)."""
    m = NORM_MIN_HOURS
    return f"""WITH ba AS (
  SELECT h.ba_code AS entity, h.hour_start_utc, h.abs_pct_error, h.temp_actual_f,
         h.regime_key, h.is_outlier, h.dq_suspect, month(h.local_date) AS month, h.local_hour
  FROM {n.g("ba_hour")} h
  WHERE h.hour_start_utc >= {start} AND h.abs_pct_error IS NOT NULL
),
ba_norm AS (
  SELECT b.*, coalesce(
           CASE WHEN e.n_hours >= {m} THEN e.p90_abs_pct_error END,
           CASE WHEN a.n_hours >= {m} THEN a.p90_abs_pct_error END,
           CASE WHEN z.n_hours >= {m} THEN z.p90_abs_pct_error END) AS norm_p90
  FROM ba b
  LEFT JOIN {n.g("ba_error_norm")} e ON e.ba_code = b.entity AND e.month = b.month
       AND e.local_hour = b.local_hour AND e.regime_key = coalesce(b.regime_key, -99)
  LEFT JOIN {n.g("ba_error_norm")} a ON a.ba_code = b.entity AND a.month = b.month
       AND a.local_hour IS NULL AND a.regime_key = coalesce(b.regime_key, -99)
  LEFT JOIN {n.g("ba_error_norm")} z ON z.ba_code = b.entity AND z.month = b.month
       AND z.local_hour = b.local_hour AND z.regime_key = 0
),
zone AS (
  SELECT h.zone AS entity, h.hour_start_utc, h.abs_pct_error, month(h.local_date) AS month,
         h.local_hour
  FROM {n.g("nyiso_zone_hour")} h
  WHERE h.hour_start_utc >= {start} AND h.abs_pct_error IS NOT NULL
),
zone_hist AS (
  SELECT zone AS entity, month(local_date) AS month, local_hour, count(*) AS n_hours,
         percentile_approx(abs_pct_error, 0.9) AS p90
  FROM {n.g("nyiso_zone_hour")}
  WHERE hour_start_utc < {start} AND abs_pct_error IS NOT NULL
    AND abs_pct_error <= {OUTLIER_ABS_PCT}
  GROUP BY zone, month(local_date), local_hour
),
unioned AS (
  SELECT 'ba' AS entity_type, entity, hour_start_utc, abs_pct_error, norm_p90,
         temp_actual_f, regime_key,
         (NOT is_outlier AND NOT dq_suspect AND norm_p90 IS NOT NULL
          AND abs_pct_error > norm_p90) AS is_alert
  FROM ba_norm
  UNION ALL
  SELECT 'nyiso_zone', z.entity, z.hour_start_utc, z.abs_pct_error,
         CASE WHEN zh.n_hours >= {m} THEN zh.p90 END,
         CAST(NULL AS DOUBLE), CAST(NULL AS INT),
         (z.abs_pct_error <= {OUTLIER_ABS_PCT} AND zh.n_hours >= {m} AND z.abs_pct_error > zh.p90)
  FROM zone z
  LEFT JOIN zone_hist zh ON zh.entity = z.entity AND zh.month = z.month
       AND zh.local_hour = z.local_hour
)
SELECT entity_type, entity, hour_start_utc, abs_pct_error, norm_p90,
       abs_pct_error / norm_p90 AS ratio, temp_actual_f, regime_key,
       coalesce(is_alert, false) AS is_alert,
       current_timestamp() AS first_alerted_utc, current_timestamp() AS updated_utc
FROM unioned"""


def live_alerts_merge(target: str, source: str) -> str:
    """Keep first_alerted_utc; drop alerts that a later revision cleared."""
    return f"""MERGE INTO {target} t USING {source} s
ON t.entity_type = s.entity_type AND t.entity = s.entity AND t.hour_start_utc = s.hour_start_utc
WHEN MATCHED AND NOT s.is_alert THEN DELETE
WHEN MATCHED THEN UPDATE SET t.abs_pct_error = s.abs_pct_error, t.norm_p90 = s.norm_p90,
  t.ratio = s.ratio, t.temp_actual_f = s.temp_actual_f, t.regime_key = s.regime_key,
  t.updated_utc = s.updated_utc
WHEN NOT MATCHED AND s.is_alert THEN INSERT (entity_type, entity, hour_start_utc, abs_pct_error,
  norm_p90, ratio, temp_actual_f, regime_key, first_alerted_utc, updated_utc)
  VALUES (s.entity_type, s.entity, s.hour_start_utc, s.abs_pct_error, s.norm_p90, s.ratio,
  s.temp_actual_f, s.regime_key, s.first_alerted_utc, s.updated_utc)"""
