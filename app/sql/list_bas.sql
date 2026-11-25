-- Reference: the balancing authorities in the warehouse (current DIM_BA version) with coverage.
-- Grain of the result: one row per BA_CODE (current version), regional totals excluded.
-- Binds: none
-- Why it is correct:
-- * Starts from the current DIM_BA row per code (the unknown member BA_SK = -1 excluded); LEFT
--   JOIN to per-code fact stats, so a BA in the dimension with no hours still appears
--   (N_HOURS = 0) instead of vanishing.
-- * Stats are grouped by the fact's natural BA_CODE, so the hours of every SCD2 version count
--   toward the same BA.
-- * DQ_SUSPECT is true when any of the BA's hours carry the Gold flag (it is set per BA).
WITH stats AS (
    SELECT
        f.BA_CODE,
        COUNT(*) AS N_HOURS,
        COUNT(f.FORECAST_MW) AS N_FORECAST_HOURS,
        MIN(f.HOUR_START_UTC) AS FIRST_HOUR_UTC,
        MAX(f.HOUR_START_UTC) AS LAST_HOUR_UTC,
        BOOLOR_AGG(COALESCE(f.DQ_SUSPECT, FALSE)) AS DQ_SUSPECT
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    GROUP BY f.BA_CODE
)
SELECT
    cur.BA_CODE,
    cur.BA_NAME,
    cur.REGION_CODE,
    cur.TIME_ZONE,
    cur.PUBLISHES_FORECAST,
    COALESCE(s.N_HOURS, 0) AS N_HOURS,
    COALESCE(s.N_FORECAST_HOURS, 0) AS N_FORECAST_HOURS,
    s.FIRST_HOUR_UTC,
    s.LAST_HOUR_UTC,
    COALESCE(s.DQ_SUSPECT, FALSE) AS DQ_SUSPECT
FROM GRIDWATCH.DW.DIM_BA cur
LEFT JOIN stats s ON s.BA_CODE = cur.BA_CODE
WHERE cur.IS_CURRENT
  AND cur.BA_SK > 0
  AND NOT COALESCE(cur.IS_REGION, FALSE)
ORDER BY cur.BA_CODE
