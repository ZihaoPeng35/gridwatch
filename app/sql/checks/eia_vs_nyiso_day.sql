-- Check: EIA-930 says New York used X MWh a day; do NYISO's own zone loads add up to the same?
-- Grain of the result: one row per UTC day in [:start_date, :end_date].
-- Binds: :start_date, :end_date   UTC dates YYYY-MM-DD (inclusive); NULL = the last 14 days of
--                                 zone data
-- Why it is correct:
-- * Two independent publishers, one quantity: EIA BA NYIS hourly demand (FACT_BA_HOUR) and the
--   sum of the 11 NYISO zone hourly loads (FACT_NYISO_ZONE_HOUR, from 5-min pal readings).
--   Joining hour by hour on HOUR_START_UTC first, then summing per day, compares only hours that
--   both sides have, so a missing hour on one side cannot fake a difference.
-- * Week 8 measured the hourly difference: median -0.05 %, p95 |diff| 1.1 %. A day passes when
--   |diff| <= 2 %. The day-ahead forecasts must match almost exactly (EIA republishes NYISO's).
WITH bounds AS (
    SELECT
        COALESCE(TO_DATE(:start_date), DATEADD(day, -13, m.LAST_DAY)) AS START_DAY,
        COALESCE(TO_DATE(:end_date), m.LAST_DAY) AS END_DAY
    FROM (
        SELECT TO_DATE(MAX(zh.HOUR_START_UTC)) AS LAST_DAY
        FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR zh
        WHERE zh.ACTUAL_MW IS NOT NULL
    ) m
),
eia AS (
    SELECT f.HOUR_START_UTC, f.DEMAND_MW, f.FORECAST_MW
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    JOIN bounds bd
        ON f.HOUR_START_UTC >= bd.START_DAY
        AND f.HOUR_START_UTC < DATEADD(day, 1, bd.END_DAY)
    WHERE f.BA_CODE = 'NYIS'
      AND f.DEMAND_MW IS NOT NULL
),
nyiso AS (
    SELECT
        f.HOUR_START_UTC,
        SUM(f.ACTUAL_MW) AS ACTUAL_MW,
        SUM(f.DA_FORECAST_MW) AS DA_FORECAST_MW,
        COUNT(*) AS N_ZONES
    FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR f
    JOIN bounds bd
        ON f.HOUR_START_UTC >= bd.START_DAY
        AND f.HOUR_START_UTC < DATEADD(day, 1, bd.END_DAY)
    WHERE f.ZONE <> 'NYISO'
      AND f.ACTUAL_MW IS NOT NULL
    GROUP BY f.HOUR_START_UTC
),
hours AS (
    SELECT
        TO_DATE(e.HOUR_START_UTC) AS UTC_DAY,
        e.DEMAND_MW,
        e.FORECAST_MW,
        n.ACTUAL_MW,
        n.DA_FORECAST_MW,
        n.N_ZONES
    FROM eia e
    JOIN nyiso n ON n.HOUR_START_UTC = e.HOUR_START_UTC
)
SELECT
    UTC_DAY,
    COUNT(*) AS N_HOURS,
    MIN(N_ZONES) AS MIN_ZONES,
    SUM(DEMAND_MW) AS EIA_DEMAND_MWH,
    SUM(ACTUAL_MW) AS NYISO_ZONES_MWH,
    SUM(ACTUAL_MW) / NULLIF(SUM(DEMAND_MW), 0) - 1 AS DEMAND_DIFF_PCT,
    SUM(DA_FORECAST_MW) / NULLIF(SUM(FORECAST_MW), 0) - 1 AS FORECAST_DIFF_PCT,
    COALESCE(ABS(SUM(ACTUAL_MW) / NULLIF(SUM(DEMAND_MW), 0) - 1) <= 0.02, FALSE) AS PASSED
FROM hours
GROUP BY UTC_DAY
ORDER BY UTC_DAY
