-- Check: demand summed per region and UTC day vs the expected hour count and the week before.
-- Grain of the result: one row per DIM_BA region x UTC day, for the 7 days ending :check_date.
-- Binds: :check_date   UTC date YYYY-MM-DD (last day shown); NULL = the last complete UTC day
-- Why it is correct:
-- * A UTC day has exactly 24 hours for every BA (no DST in UTC), so EXPECTED_ROWS = BAs x 24 and
--   MISSING_DEMAND_HOURS shows reporting holes exactly.
-- * DEMAND_MWH = sum of hourly MW over the day = energy in MWh (one hour per row).
-- * Plausibility: the same weekday one week earlier (LAG 7 over the day order per region, the
--   window spans 14 days so day 1 has a comparison). |change| > 25 % is flagged, which catches
--   unit errors, double loads and missing BAs, not weather.
WITH anchor AS (
    SELECT COALESCE(
        TO_DATE(:check_date),
        (SELECT DATEADD(day, -1, TO_DATE(MAX(b.HOUR_START_UTC)))
         FROM GRIDWATCH.DW.FACT_BA_HOUR b WHERE b.DEMAND_MW IS NOT NULL)
    ) AS CHECK_DATE
),
days AS (
    SELECT
        cur.REGION_CODE,
        TO_DATE(f.HOUR_START_UTC) AS UTC_DAY,
        COUNT(DISTINCT cur.BA_CODE) AS N_BAS,
        COUNT(*) AS N_ROWS,
        SUM(IFF(f.DEMAND_MW IS NULL, 1, 0)) AS MISSING_DEMAND_HOURS,
        SUM(f.DEMAND_MW) AS DEMAND_MWH,
        SUM(f.FORECAST_MW) AS FORECAST_MWH
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    LEFT JOIN GRIDWATCH.DW.DIM_BA cur
        ON cur.BA_CODE = f.BA_CODE AND cur.IS_CURRENT AND cur.BA_SK > 0
    JOIN anchor a
        ON f.HOUR_START_UTC >= DATEADD(day, -13, a.CHECK_DATE)
        AND f.HOUR_START_UTC < DATEADD(day, 1, a.CHECK_DATE)
    GROUP BY cur.REGION_CODE, TO_DATE(f.HOUR_START_UTC)
),
cmp AS (
    SELECT
        dy.*,
        LAG(dy.DEMAND_MWH, 7) OVER (PARTITION BY dy.REGION_CODE ORDER BY dy.UTC_DAY)
            AS DEMAND_MWH_WEEK_BEFORE
    FROM days dy
)
SELECT
    c.REGION_CODE,
    c.UTC_DAY,
    c.N_BAS,
    c.N_ROWS,
    c.N_BAS * 24 AS EXPECTED_ROWS,
    c.MISSING_DEMAND_HOURS,
    c.DEMAND_MWH,
    c.FORECAST_MWH,
    c.DEMAND_MWH_WEEK_BEFORE,
    c.DEMAND_MWH / NULLIF(c.DEMAND_MWH_WEEK_BEFORE, 0) - 1 AS CHANGE_VS_WEEK_BEFORE,
    c.N_ROWS = c.N_BAS * 24
        AND COALESCE(ABS(c.DEMAND_MWH / NULLIF(c.DEMAND_MWH_WEEK_BEFORE, 0) - 1) <= 0.25, TRUE)
        AS PASSED
FROM cmp c
CROSS JOIN anchor a
WHERE c.UTC_DAY > DATEADD(day, -7, a.CHECK_DATE)
ORDER BY c.REGION_CODE, c.UTC_DAY
