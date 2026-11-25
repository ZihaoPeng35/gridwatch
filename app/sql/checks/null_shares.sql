-- Check: share of missing values per measure, and how many hours each EDA rule removes.
-- Grain of the result: one row per fact x measure.
-- Binds: none
-- Why it is correct:
-- * COUNT(col) counts non-null values, so 1 - COUNT(col) / COUNT(*) is the null share. Week 8 EDA
--   on the EIA bulk files measured ~12.6 % blank demand and forecast cells: EXPECTED_MAX bounds it.
-- * Outlier and dq_suspect shares are rows flagged / rows, the hours the analysis leaves out.
-- * Weather columns are expected to be null before 2021 (no archived forecasts), so their share is
--   reported but not judged.
WITH b AS (
    SELECT
        COUNT(*) AS N,
        COUNT(f.DEMAND_MW) AS N_DEMAND,
        COUNT(f.FORECAST_MW) AS N_FORECAST,
        COUNT(f.ABS_PCT_ERROR) AS N_APE,
        COUNT(f.TEMP_ACTUAL_F) AS N_TEMP_ACTUAL,
        COUNT(f.TEMP_FORECAST_F) AS N_TEMP_FORECAST,
        COUNT(f.TEMP_ERA5_F) AS N_TEMP_ERA5,
        SUM(IFF(COALESCE(f.IS_OUTLIER, FALSE), 1, 0)) AS N_OUTLIER,
        SUM(IFF(COALESCE(f.DQ_SUSPECT, FALSE), 1, 0)) AS N_DQ
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
),
z AS (
    SELECT
        COUNT(*) AS N,
        COUNT(f.ACTUAL_MW) AS N_ACTUAL,
        COUNT(f.DA_FORECAST_MW) AS N_FORECAST,
        COUNT(f.RT_MINUS_DA) AS N_GAP
    FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR f
),
m AS (
    SELECT 'FACT_BA_HOUR' AS TABLE_NAME, 'DEMAND_MW null' AS MEASURE,
           1 - N_DEMAND / NULLIF(N, 0) AS SHARE, 0.20 AS EXPECTED_MAX FROM b
    UNION ALL
    SELECT 'FACT_BA_HOUR', 'FORECAST_MW null', 1 - N_FORECAST / NULLIF(N, 0), 0.25 FROM b
    UNION ALL
    SELECT 'FACT_BA_HOUR', 'ABS_PCT_ERROR null', 1 - N_APE / NULLIF(N, 0), 0.30 FROM b
    UNION ALL
    SELECT 'FACT_BA_HOUR', 'TEMP_ACTUAL_F null', 1 - N_TEMP_ACTUAL / NULLIF(N, 0), NULL FROM b
    UNION ALL
    SELECT 'FACT_BA_HOUR', 'TEMP_FORECAST_F null', 1 - N_TEMP_FORECAST / NULLIF(N, 0), NULL FROM b
    UNION ALL
    SELECT 'FACT_BA_HOUR', 'TEMP_ERA5_F null', 1 - N_TEMP_ERA5 / NULLIF(N, 0), NULL FROM b
    UNION ALL
    SELECT 'FACT_BA_HOUR', 'IS_OUTLIER share', N_OUTLIER / NULLIF(N, 0), 0.05 FROM b
    UNION ALL
    SELECT 'FACT_BA_HOUR', 'DQ_SUSPECT share', N_DQ / NULLIF(N, 0), 0.20 FROM b
    UNION ALL
    SELECT 'FACT_NYISO_ZONE_HOUR', 'ACTUAL_MW null', 1 - N_ACTUAL / NULLIF(N, 0), 0.05 FROM z
    UNION ALL
    SELECT 'FACT_NYISO_ZONE_HOUR', 'DA_FORECAST_MW null', 1 - N_FORECAST / NULLIF(N, 0), 0.10 FROM z
    UNION ALL
    SELECT 'FACT_NYISO_ZONE_HOUR', 'RT_MINUS_DA null', 1 - N_GAP / NULLIF(N, 0), NULL FROM z
)
SELECT
    m.TABLE_NAME,
    m.MEASURE,
    m.SHARE,
    m.EXPECTED_MAX,
    IFF(m.EXPECTED_MAX IS NULL, NULL, COALESCE(m.SHARE <= m.EXPECTED_MAX, FALSE)) AS PASSED
FROM m
ORDER BY m.TABLE_NAME, m.MEASURE
