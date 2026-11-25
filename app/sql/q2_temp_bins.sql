-- Q2 Why: does the load miss grow with the temperature-forecast miss?
-- Grain of the result: one row per bin of |temperature forecast error| (deg F).
-- Binds: :start_date, :end_date   local dates YYYY-MM-DD (archived weather forecasts start 2021)
--        :ba_code                 NULL = all ranked BAs pooled, else one BA
--        :season                  NULL = all, else winter | spring | summer | fall
-- Why it is correct:
-- * The temperature error is recomputed here as TEMP_FORECAST_F - TEMP_ERA5_F (GFS day-1 forecast
--   minus ERA5 reanalysis, same sign convention as error_mw), so the bins do not depend on how
--   Gold signed TEMP_ERROR_F. Both are gridded, so the error is grid vs grid; TEMP_ACTUAL_F (NOAA
--   ISD stations) would mix a station-vs-grid offset into every hour. Hours missing either
--   temperature are excluded, not binned as zero.
-- * Bins are half-open [low, high) on the ABSOLUTE error, so every hour lands in exactly one bin.
-- * Mean and median APE per bin plus N_HOURS: a rising staircase with large N is the evidence;
--   LIFT_VS_FIRST_BIN divides by the 0-1 F bin through a window over the result.
WITH base AS (
    SELECT
        ABS(f.TEMP_FORECAST_F - f.TEMP_ERA5_F) AS ABS_TEMP_ERR_F,
        f.ABS_PCT_ERROR
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    JOIN GRIDWATCH.DW.DIM_DATE d ON d.DATE_KEY = f.DATE_KEY
    WHERE d.DATE BETWEEN TO_DATE(:start_date) AND TO_DATE(:end_date)
      AND f.ABS_PCT_ERROR IS NOT NULL
      AND f.TEMP_FORECAST_F IS NOT NULL
      AND f.TEMP_ERA5_F IS NOT NULL
      AND NOT COALESCE(f.IS_OUTLIER, FALSE)
      AND NOT COALESCE(f.DQ_SUSPECT, FALSE)
      AND (:ba_code IS NULL OR f.BA_CODE = :ba_code)
      AND (:season IS NULL OR LOWER(d.SEASON) = LOWER(:season))
),
binned AS (
    SELECT
        CASE
            WHEN ABS_TEMP_ERR_F < 1 THEN 1
            WHEN ABS_TEMP_ERR_F < 2 THEN 2
            WHEN ABS_TEMP_ERR_F < 4 THEN 3
            WHEN ABS_TEMP_ERR_F < 6 THEN 4
            WHEN ABS_TEMP_ERR_F < 10 THEN 5
            ELSE 6
        END AS BIN_KEY,
        ABS_TEMP_ERR_F,
        ABS_PCT_ERROR
    FROM base
),
bins AS (
    SELECT
        BIN_KEY,
        COUNT(*) AS N_HOURS,
        AVG(ABS_TEMP_ERR_F) AS MEAN_ABS_TEMP_ERR_F,
        AVG(ABS_PCT_ERROR) AS MEAN_APE,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY ABS_PCT_ERROR) AS MEDIAN_APE,
        PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY ABS_PCT_ERROR) AS P90_APE
    FROM binned
    GROUP BY BIN_KEY
)
SELECT
    BIN_KEY,
    CASE BIN_KEY
        WHEN 1 THEN '0-1F' WHEN 2 THEN '1-2F' WHEN 3 THEN '2-4F'
        WHEN 4 THEN '4-6F' WHEN 5 THEN '6-10F' ELSE '>=10F'
    END AS BIN_LABEL,
    N_HOURS,
    N_HOURS / SUM(N_HOURS) OVER () AS SHARE_OF_HOURS,
    MEAN_ABS_TEMP_ERR_F,
    MEAN_APE,
    MEDIAN_APE,
    P90_APE,
    MEAN_APE / NULLIF(FIRST_VALUE(MEAN_APE) OVER (ORDER BY BIN_KEY), 0) AS LIFT_VS_FIRST_BIN
FROM bins
ORDER BY BIN_KEY
