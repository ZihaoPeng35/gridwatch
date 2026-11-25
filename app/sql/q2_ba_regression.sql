-- Q2 Why: per BA, how much of the load-forecast miss follows the temperature-forecast miss?
-- Grain of the result: one row per BA (natural BA_CODE).
-- Binds: :start_date, :end_date   local dates YYYY-MM-DD (2021+ has archived weather forecasts)
--        :season                  NULL = all, else winter | spring | summer | fall
--        :min_hours               smallest sample a BA needs
-- Why it is correct:
-- * Two regressions per BA, both from Snowflake's linear-regression aggregates over hours:
--   1. Size: APE on |temp error|. R2_ABS = REGR_R2 is the share of the variance of the hourly miss
--      that the size of the temperature miss explains ("share of miss explained").
--   2. Direction: signed pct error (error_mw / demand_mw) on the signed temperature error. In
--      summer a too-warm forecast should give an over-forecast (positive slope); in winter the
--      opposite. SLOPE_SIGNED_PER_F is percentage points of load per deg F.
-- * Temperature error = TEMP_FORECAST_F - TEMP_ERA5_F: GFS day-1 forecast vs ERA5 reanalysis,
--   both gridded. TEMP_ACTUAL_F (NOAA ISD stations) would add a station-vs-grid offset that is
--   not a forecast miss and would bias the signed slope.
-- * REGR_* ignore pairs with a null on either side, and the WHERE clause drops such hours anyway,
--   so N_HOURS is exactly the regression sample.
-- * RANK_R2 orders the BAs whose misses are most weather-driven.
WITH base AS (
    SELECT
        f.BA_CODE,
        COALESCE(cur.BA_NAME, f.BA_CODE) AS BA_NAME,
        f.ABS_PCT_ERROR,
        f.ERROR_MW / NULLIF(f.DEMAND_MW, 0) AS SIGNED_PCT_ERROR,
        f.TEMP_FORECAST_F - f.TEMP_ERA5_F AS TEMP_ERR_F
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    LEFT JOIN GRIDWATCH.DW.DIM_BA cur
        ON cur.BA_CODE = f.BA_CODE AND cur.IS_CURRENT AND cur.BA_SK > 0
    JOIN GRIDWATCH.DW.DIM_DATE d ON d.DATE_KEY = f.DATE_KEY
    WHERE d.DATE BETWEEN TO_DATE(:start_date) AND TO_DATE(:end_date)
      AND f.ABS_PCT_ERROR IS NOT NULL
      AND f.TEMP_FORECAST_F IS NOT NULL
      AND f.TEMP_ERA5_F IS NOT NULL
      AND NOT COALESCE(f.IS_OUTLIER, FALSE)
      AND NOT COALESCE(f.DQ_SUSPECT, FALSE)
      AND NOT COALESCE(cur.IS_REGION, FALSE)
      AND (:season IS NULL OR LOWER(d.SEASON) = LOWER(:season))
),
per_ba AS (
    SELECT
        BA_CODE,
        BA_NAME,
        COUNT(*) AS N_HOURS,
        AVG(ABS(TEMP_ERR_F)) AS MEAN_ABS_TEMP_ERR_F,
        AVG(ABS_PCT_ERROR) AS MAPE,
        REGR_SLOPE(ABS_PCT_ERROR, ABS(TEMP_ERR_F)) AS SLOPE_ABS_PER_F,
        REGR_R2(ABS_PCT_ERROR, ABS(TEMP_ERR_F)) AS R2_ABS,
        CORR(ABS_PCT_ERROR, ABS(TEMP_ERR_F)) AS CORR_ABS,
        REGR_SLOPE(SIGNED_PCT_ERROR, TEMP_ERR_F) AS SLOPE_SIGNED_PER_F,
        REGR_R2(SIGNED_PCT_ERROR, TEMP_ERR_F) AS R2_SIGNED,
        CORR(SIGNED_PCT_ERROR, TEMP_ERR_F) AS CORR_SIGNED
    FROM base
    GROUP BY BA_CODE, BA_NAME
    HAVING COUNT(*) >= :min_hours
)
SELECT
    BA_CODE,
    BA_NAME,
    N_HOURS,
    MEAN_ABS_TEMP_ERR_F,
    MAPE,
    SLOPE_ABS_PER_F,
    R2_ABS,
    CORR_ABS,
    SLOPE_SIGNED_PER_F,
    R2_SIGNED,
    CORR_SIGNED,
    RANK() OVER (ORDER BY R2_SIGNED DESC NULLS LAST) AS RANK_R2
FROM per_ba
ORDER BY RANK_R2, BA_CODE
