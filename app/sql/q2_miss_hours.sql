-- Q2 Why: are "miss hours" (error above the BA's own p90 norm) hours with a bad weather forecast?
-- Grain of the result: one row per BA (natural BA_CODE).
-- Binds: :start_date, :end_date   local dates YYYY-MM-DD for the hours evaluated (2021+)
--        :big_temp_err_f          |temp error| (deg F) counted as a "big" weather miss, e.g. 4
--        :min_hours               smallest sample a BA needs
-- Why it is correct:
-- * The norm is Gold's ba_error_norm (DW.BA_ERROR_NORM), the same yardstick the live alerts use:
--   p90 of non-outlier APE per BA x calendar month x local hour x temperature regime. Rows with
--   LOCAL_HOUR NULL are the (BA, month, regime) fallback, used when the fine cell has < 20 hours
--   or does not exist.
-- * A miss hour is APE > its norm, so by construction about 10 % of hours are misses per BA. The
--   question is whether they coincide with weather misses: compare the mean |temp error| and the
--   share of "big" temp errors in miss hours vs the other hours (TEMP_ERR_LIFT > 1 = yes).
-- * |temp error| = |TEMP_FORECAST_F - TEMP_ERA5_F|: GFS day-1 forecast vs ERA5 reanalysis, both
--   gridded, so a constant station-vs-grid offset (TEMP_ACTUAL_F is NOAA ISD) cannot pose as a
--   weather miss. The norm's regime still comes from REGIME_KEY (station temperature), as in Q4.
-- * Each evaluated hour joins at most one fine and one fallback norm row (the norm table's key is
--   BA x month x local hour x regime), so the joins cannot multiply rows.
WITH norm_fine AS (
    SELECT n.BA_CODE, n.MONTH, n.LOCAL_HOUR, n.REGIME_KEY, n.N_HOURS,
           n.P90_ABS_PCT_ERROR AS P90
    FROM GRIDWATCH.DW.BA_ERROR_NORM n
    WHERE n.LOCAL_HOUR IS NOT NULL
),
norm_coarse AS (
    SELECT n.BA_CODE, n.MONTH, n.REGIME_KEY, n.P90_ABS_PCT_ERROR AS P90
    FROM GRIDWATCH.DW.BA_ERROR_NORM n
    WHERE n.LOCAL_HOUR IS NULL
),
evaluated AS (
    SELECT
        f.BA_CODE,
        COALESCE(cur.BA_NAME, f.BA_CODE) AS BA_NAME,
        f.ABS_PCT_ERROR,
        ABS(f.TEMP_FORECAST_F - f.TEMP_ERA5_F) AS ABS_TEMP_ERR_F,
        COALESCE(IFF(nf.N_HOURS >= 20, nf.P90, NULL), nc.P90) AS NORM_P90
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    LEFT JOIN GRIDWATCH.DW.DIM_BA cur
        ON cur.BA_CODE = f.BA_CODE AND cur.IS_CURRENT AND cur.BA_SK > 0
    JOIN GRIDWATCH.DW.DIM_DATE d ON d.DATE_KEY = f.DATE_KEY
    LEFT JOIN norm_fine nf
        ON nf.BA_CODE = f.BA_CODE AND nf.MONTH = d.MONTH
        AND nf.LOCAL_HOUR = f.HOUR_KEY AND nf.REGIME_KEY = f.REGIME_KEY
    LEFT JOIN norm_coarse nc
        ON nc.BA_CODE = f.BA_CODE AND nc.MONTH = d.MONTH AND nc.REGIME_KEY = f.REGIME_KEY
    WHERE d.DATE BETWEEN TO_DATE(:start_date) AND TO_DATE(:end_date)
      AND f.ABS_PCT_ERROR IS NOT NULL
      AND f.TEMP_FORECAST_F IS NOT NULL
      AND f.TEMP_ERA5_F IS NOT NULL
      AND NOT COALESCE(f.IS_OUTLIER, FALSE)
      AND NOT COALESCE(f.DQ_SUSPECT, FALSE)
      AND NOT COALESCE(cur.IS_REGION, FALSE)
),
flagged AS (
    SELECT
        BA_CODE,
        BA_NAME,
        ABS_TEMP_ERR_F,
        IFF(ABS_PCT_ERROR > NORM_P90, 1, 0) AS IS_MISS,
        IFF(ABS_TEMP_ERR_F >= :big_temp_err_f, 1, 0) AS IS_BIG_TEMP_ERR
    FROM evaluated
    WHERE NORM_P90 IS NOT NULL
),
per_ba AS (
    SELECT
        BA_CODE,
        BA_NAME,
        COUNT(*) AS N_HOURS,
        SUM(IS_MISS) AS N_MISS,
        AVG(IFF(IS_MISS = 1, ABS_TEMP_ERR_F, NULL)) AS MEAN_ABS_TEMP_ERR_MISS,
        AVG(IFF(IS_MISS = 0, ABS_TEMP_ERR_F, NULL)) AS MEAN_ABS_TEMP_ERR_NORMAL,
        AVG(IFF(IS_MISS = 1, IS_BIG_TEMP_ERR, NULL)) AS SHARE_BIG_TEMP_ERR_MISS,
        AVG(IFF(IS_MISS = 0, IS_BIG_TEMP_ERR, NULL)) AS SHARE_BIG_TEMP_ERR_NORMAL
    FROM flagged
    GROUP BY BA_CODE, BA_NAME
    HAVING COUNT(*) >= :min_hours
)
SELECT
    BA_CODE,
    BA_NAME,
    N_HOURS,
    N_MISS,
    N_MISS / NULLIF(N_HOURS, 0) AS MISS_RATE,
    MEAN_ABS_TEMP_ERR_MISS,
    MEAN_ABS_TEMP_ERR_NORMAL,
    MEAN_ABS_TEMP_ERR_MISS / NULLIF(MEAN_ABS_TEMP_ERR_NORMAL, 0) AS TEMP_ERR_LIFT,
    SHARE_BIG_TEMP_ERR_MISS,
    SHARE_BIG_TEMP_ERR_NORMAL,
    RANK() OVER (ORDER BY MEAN_ABS_TEMP_ERR_MISS / NULLIF(MEAN_ABS_TEMP_ERR_NORMAL, 0) DESC NULLS LAST)
        AS RANK_LIFT
FROM per_ba
ORDER BY RANK_LIFT, BA_CODE
