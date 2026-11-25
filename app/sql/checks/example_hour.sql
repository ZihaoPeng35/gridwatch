-- Check: one hand-checkable hour. Every derived column is recomputed from its inputs.
-- Grain of the result: one row: one BA x one UTC hour.
-- Binds: :ba_code          BA_CODE (natural key)
--        :hour_start_utc   'YYYY-MM-DD HH:MI:SS' UTC, or NULL = the BA's latest hour with a valid
--                          demand/forecast pair and a temperature
-- Why it is correct:
-- * Shows the raw inputs (demand, forecast, temperatures) next to the stored derived values and
--   the values recomputed here with the contract formulas:
--   error = forecast - demand, APE = |error| / demand, outlier = APE > 0.5, regime from the
--   DIM_TEMP_REGIME bounds [LOW_F, HIGH_F), hour end = start + 1 h, local hour from the BA's
--   IANA time zone (CONVERT_TIMEZONE). Each *_OK column is TRUE when stored = recomputed.
-- * Anyone can check the row with a calculator; the EIA web grid monitor shows the same hour.
WITH pick AS (
    SELECT
        f.BA_CODE, cur.BA_NAME, cur.TIME_ZONE,
        f.HOUR_START_UTC, f.HOUR_END_UTC, f.HOUR_KEY, f.DEMAND_MW, f.FORECAST_MW, f.ERROR_MW,
        f.ABS_PCT_ERROR, f.IS_OUTLIER, f.TEMP_ACTUAL_F, f.TEMP_FORECAST_F, f.REGIME_KEY
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    LEFT JOIN GRIDWATCH.DW.DIM_BA cur
        ON cur.BA_CODE = f.BA_CODE AND cur.IS_CURRENT AND cur.BA_SK > 0
    WHERE f.BA_CODE = :ba_code
      AND (
          (:hour_start_utc IS NOT NULL AND f.HOUR_START_UTC = TO_TIMESTAMP_NTZ(:hour_start_utc))
          OR (:hour_start_utc IS NULL AND f.DEMAND_MW > 0 AND f.FORECAST_MW IS NOT NULL
              AND f.TEMP_ACTUAL_F IS NOT NULL)
      )
    QUALIFY ROW_NUMBER() OVER (ORDER BY f.HOUR_START_UTC DESC) = 1
)
SELECT
    p.BA_CODE,
    p.BA_NAME,
    p.HOUR_START_UTC,
    p.HOUR_END_UTC,
    p.HOUR_END_UTC = DATEADD(hour, 1, p.HOUR_START_UTC) AS HOUR_END_OK,
    p.HOUR_KEY AS LOCAL_HOUR,
    HOUR(CONVERT_TIMEZONE('UTC', p.TIME_ZONE, p.HOUR_START_UTC)) AS LOCAL_HOUR_RECOMPUTED,
    p.HOUR_KEY = HOUR(CONVERT_TIMEZONE('UTC', p.TIME_ZONE, p.HOUR_START_UTC)) AS LOCAL_HOUR_OK,
    p.DEMAND_MW,
    p.FORECAST_MW,
    p.ERROR_MW,
    p.FORECAST_MW - p.DEMAND_MW AS ERROR_MW_RECOMPUTED,
    COALESCE(ABS(p.ERROR_MW - (p.FORECAST_MW - p.DEMAND_MW)) < 0.001, FALSE) AS ERROR_OK,
    p.ABS_PCT_ERROR,
    ABS(p.FORECAST_MW - p.DEMAND_MW) / NULLIF(p.DEMAND_MW, 0) AS APE_RECOMPUTED,
    COALESCE(
        ABS(p.ABS_PCT_ERROR - ABS(p.FORECAST_MW - p.DEMAND_MW) / NULLIF(p.DEMAND_MW, 0)) < 1e-9,
        FALSE
    ) AS APE_OK,
    p.IS_OUTLIER,
    COALESCE(p.IS_OUTLIER = (ABS(p.FORECAST_MW - p.DEMAND_MW) / NULLIF(p.DEMAND_MW, 0) > 0.5), FALSE)
        AS OUTLIER_OK,
    p.TEMP_ACTUAL_F,
    p.TEMP_FORECAST_F,
    p.REGIME_KEY,
    r.REGIME_KEY AS REGIME_KEY_RECOMPUTED,
    r.LABEL AS REGIME_LABEL,
    EQUAL_NULL(p.REGIME_KEY, r.REGIME_KEY) AS REGIME_OK
FROM pick p
LEFT JOIN GRIDWATCH.DW.DIM_TEMP_REGIME r
    ON (r.LOW_F IS NULL OR p.TEMP_ACTUAL_F >= r.LOW_F)
    AND (r.HIGH_F IS NULL OR p.TEMP_ACTUAL_F < r.HIGH_F)
