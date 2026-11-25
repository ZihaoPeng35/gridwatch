-- Q1 Where & when: when (season x local hour) do day-ahead forecasts miss most?
-- Grain of the result: one row per season x local hour (4 x 24 cells).
-- Binds: :start_date, :end_date   local dates YYYY-MM-DD (inclusive)
--        :regime_key              NULL = all, else 1-7
--        :ba_code                 NULL = all ranked BAs pooled, else one BA
-- Why it is correct:
-- * Season and hour are the BA's LOCAL date and hour (DIM_DATE via DATE_KEY, HOUR_KEY), so
--   "5 pm" means 5 pm where the load is, not 5 pm UTC.
-- * Pooling: every non-outlier BA-hour of a non-dq_suspect BA counts once, so the cell median is
--   a median over BA-hours. N_BAS shows how many BAs a cell rests on.
-- * HOUR_RANK_IN_SEASON (RANK over PARTITION BY season) marks each season's worst hours.
WITH base AS (
    SELECT
        LOWER(d.SEASON) AS SEASON,
        f.HOUR_KEY AS LOCAL_HOUR,
        f.BA_CODE,
        f.ABS_PCT_ERROR
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    JOIN GRIDWATCH.DW.DIM_DATE d ON d.DATE_KEY = f.DATE_KEY
    WHERE d.DATE BETWEEN TO_DATE(:start_date) AND TO_DATE(:end_date)
      AND f.ABS_PCT_ERROR IS NOT NULL
      AND NOT COALESCE(f.IS_OUTLIER, FALSE)
      AND NOT COALESCE(f.DQ_SUSPECT, FALSE)
      AND (:regime_key IS NULL OR f.REGIME_KEY = :regime_key)
      AND (:ba_code IS NULL OR f.BA_CODE = :ba_code)
),
cells AS (
    SELECT
        SEASON,
        LOCAL_HOUR,
        COUNT(*) AS N_HOURS,
        COUNT(DISTINCT BA_CODE) AS N_BAS,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY ABS_PCT_ERROR) AS MEDIAN_APE,
        PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY ABS_PCT_ERROR) AS P90_APE
    FROM base
    GROUP BY SEASON, LOCAL_HOUR
)
SELECT
    SEASON,
    LOCAL_HOUR,
    N_HOURS,
    N_BAS,
    MEDIAN_APE,
    P90_APE,
    RANK() OVER (PARTITION BY SEASON ORDER BY MEDIAN_APE DESC) AS HOUR_RANK_IN_SEASON
FROM cells
ORDER BY SEASON, LOCAL_HOUR
