-- Overview: is the day-ahead forecast getting better? Error by year, all ranked BAs.
-- Grain of the result: one row per local calendar year.
-- Binds: none
-- Why it is correct:
-- * Year is the BA's local year (DIM_DATE). Outliers and dq_suspect BAs are excluded, as in Q1.
-- * N_BAS changes over time (BAs start or stop publishing a forecast), so it is shown next to
--   the error; YOY_CHANGE uses LAG over the year order (window function).
WITH y AS (
    SELECT
        d.YEAR,
        COUNT(*) AS N_HOURS,
        COUNT(DISTINCT f.BA_CODE) AS N_BAS,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.ABS_PCT_ERROR) AS MEDIAN_APE,
        PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY f.ABS_PCT_ERROR) AS P90_APE
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    JOIN GRIDWATCH.DW.DIM_DATE d ON d.DATE_KEY = f.DATE_KEY
    WHERE f.ABS_PCT_ERROR IS NOT NULL
      AND NOT COALESCE(f.IS_OUTLIER, FALSE)
      AND NOT COALESCE(f.DQ_SUSPECT, FALSE)
    GROUP BY d.YEAR
)
SELECT
    YEAR,
    N_HOURS,
    N_BAS,
    MEDIAN_APE,
    P90_APE,
    MEDIAN_APE - LAG(MEDIAN_APE) OVER (ORDER BY YEAR) AS YOY_CHANGE
FROM y
ORDER BY YEAR
