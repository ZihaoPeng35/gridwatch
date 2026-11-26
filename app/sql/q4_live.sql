-- Q4 Now: the last :hours hours per BA and per NYISO zone, actual vs day-ahead forecast vs norm.
-- Grain of the result: one row per entity (BA or NYISO zone) x UTC hour in the window, including
-- the forecast-only hours ahead of the latest actual (ACTUAL_MW null).
-- Binds: :hours         window length in hours, ending at the newest hour with an actual (e.g. 48)
--        :entity_type   NULL = both, else ba | nyiso_zone
--        :alert_ratio   RATIO from which a flagged hour is an 'alert' (app: 1.5)
-- Why it is correct:
-- * The window ends at the newest hour that has an ACTUAL in either fact, not at the wall clock,
--   so the panel still shows the last live window after the stream is shut down (recorded demo).
--   LAST_ACTUAL_UTC is returned so the page can show how stale the data is.
-- * NORM_P90 is the stored alert norm when FACT_LIVE_ALERT has the hour (what the stream decided).
--   Otherwise, for a BA: Gold's DW.BA_ERROR_NORM (p90 of non-outlier APE per BA x month x local
--   hour x regime; the LOCAL_HOUR NULL row is the fallback under 20 hours), as DW.V_LIVE_PANEL
--   does. For a zone (no norm table): the same rule rebuilt from zone history BEFORE the window,
--   so the hours being judged are not part of their own yardstick.
-- * IS_ALERT = the stream raised an alert; IS_OVER_NORM = the same rule re-applied here
--   (APE > norm and not an outlier). Both are shown so a disagreement is visible, not hidden.
-- * SEVERITY: 'alert' when the stream flagged the hour and RATIO >= :alert_ratio, 'elevated'
--   when it flagged it below that, NULL otherwise (same tiers as q4_alerts).
-- * The LEFT JOIN to FACT_LIVE_ALERT is on its full key (type, entity, hour): at most one match.
WITH win AS (
    SELECT
        m.LAST_ACTUAL_UTC,
        DATEADD(hour, 1 - :hours, m.LAST_ACTUAL_UTC) AS WINDOW_START_UTC
    FROM (
        SELECT GREATEST(
            COALESCE((SELECT MAX(b.HOUR_START_UTC) FROM GRIDWATCH.DW.FACT_BA_HOUR b
                      WHERE b.DEMAND_MW IS NOT NULL), TO_TIMESTAMP_NTZ('1970-01-01')),
            COALESCE((SELECT MAX(zh.HOUR_START_UTC) FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR zh
                      WHERE zh.ACTUAL_MW IS NOT NULL), TO_TIMESTAMP_NTZ('1970-01-01'))
        ) AS LAST_ACTUAL_UTC
    ) m
),
-- Zones have no norm table: rebuild the contract norm from zone history before the window.
zone_hist AS (
    SELECT f.ZONE AS ENTITY, d.MONTH, f.HOUR_KEY AS LOCAL_HOUR, f.REGIME_KEY, f.ABS_PCT_ERROR
    FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR f
    JOIN GRIDWATCH.DW.DIM_DATE d ON d.DATE_KEY = f.DATE_KEY
    JOIN win w ON f.HOUR_START_UTC < w.WINDOW_START_UTC
    WHERE f.ABS_PCT_ERROR IS NOT NULL
      AND f.REGIME_KEY IS NOT NULL
      AND f.ABS_PCT_ERROR <= 0.5
),
norm_fine AS (
    SELECT 'ba' AS ENTITY_TYPE, n.BA_CODE AS ENTITY, n.MONTH, n.LOCAL_HOUR, n.REGIME_KEY,
           n.N_HOURS, n.P90_ABS_PCT_ERROR AS P90
    FROM GRIDWATCH.DW.BA_ERROR_NORM n
    WHERE n.LOCAL_HOUR IS NOT NULL
    UNION ALL
    SELECT 'nyiso_zone', h.ENTITY, h.MONTH, h.LOCAL_HOUR, h.REGIME_KEY,
           COUNT(*), PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY h.ABS_PCT_ERROR)
    FROM zone_hist h
    GROUP BY h.ENTITY, h.MONTH, h.LOCAL_HOUR, h.REGIME_KEY
),
norm_coarse AS (
    SELECT 'ba' AS ENTITY_TYPE, n.BA_CODE AS ENTITY, n.MONTH, n.REGIME_KEY,
           n.P90_ABS_PCT_ERROR AS P90
    FROM GRIDWATCH.DW.BA_ERROR_NORM n
    WHERE n.LOCAL_HOUR IS NULL
    UNION ALL
    SELECT 'nyiso_zone', h.ENTITY, h.MONTH, h.REGIME_KEY,
           PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY h.ABS_PCT_ERROR)
    FROM zone_hist h
    GROUP BY h.ENTITY, h.MONTH, h.REGIME_KEY
),
live AS (
    SELECT
        'ba' AS ENTITY_TYPE,
        f.BA_CODE AS ENTITY,
        COALESCE(cur.BA_NAME, f.BA_CODE) AS ENTITY_NAME,
        f.HOUR_START_UTC,
        d.MONTH,
        f.HOUR_KEY AS LOCAL_HOUR,
        f.DEMAND_MW AS ACTUAL_MW,
        f.FORECAST_MW,
        f.ERROR_MW,
        f.ABS_PCT_ERROR,
        COALESCE(f.IS_OUTLIER, FALSE) AS IS_OUTLIER,
        f.TEMP_ACTUAL_F,
        f.REGIME_KEY
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    LEFT JOIN GRIDWATCH.DW.DIM_BA cur
        ON cur.BA_CODE = f.BA_CODE AND cur.IS_LATEST AND cur.BA_SK > 0
    JOIN GRIDWATCH.DW.DIM_DATE d ON d.DATE_KEY = f.DATE_KEY
    JOIN win w ON f.HOUR_START_UTC >= w.WINDOW_START_UTC
    WHERE NOT COALESCE(cur.IS_REGION, FALSE)
    UNION ALL
    SELECT
        'nyiso_zone' AS ENTITY_TYPE,
        f.ZONE AS ENTITY,
        f.ZONE AS ENTITY_NAME,
        f.HOUR_START_UTC,
        d.MONTH,
        f.HOUR_KEY AS LOCAL_HOUR,
        f.ACTUAL_MW,
        f.DA_FORECAST_MW AS FORECAST_MW,
        f.ERROR_MW,
        f.ABS_PCT_ERROR,
        COALESCE(f.ABS_PCT_ERROR > 0.5, FALSE) AS IS_OUTLIER,
        CAST(NULL AS FLOAT) AS TEMP_ACTUAL_F,
        f.REGIME_KEY
    FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR f
    JOIN GRIDWATCH.DW.DIM_DATE d ON d.DATE_KEY = f.DATE_KEY
    JOIN win w ON f.HOUR_START_UTC >= w.WINDOW_START_UTC
    WHERE f.ZONE <> 'NYISO'
),
judged AS (
    SELECT
        l.ENTITY_TYPE,
        l.ENTITY,
        l.ENTITY_NAME,
        l.HOUR_START_UTC,
        l.ACTUAL_MW,
        l.FORECAST_MW,
        l.ERROR_MW,
        l.ABS_PCT_ERROR,
        l.IS_OUTLIER,
        COALESCE(a.NORM_P90, IFF(nf.N_HOURS >= 20, nf.P90, NULL), nc.P90) AS NORM_P90,
        a.ENTITY IS NOT NULL AS IS_ALERT,
        COALESCE(a.TEMP_ACTUAL_F, l.TEMP_ACTUAL_F) AS TEMP_ACTUAL_F,
        l.REGIME_KEY,
        a.FIRST_ALERTED_UTC
    FROM live l
    LEFT JOIN norm_fine nf
        ON nf.ENTITY_TYPE = l.ENTITY_TYPE AND nf.ENTITY = l.ENTITY AND nf.MONTH = l.MONTH
        AND nf.LOCAL_HOUR = l.LOCAL_HOUR AND nf.REGIME_KEY = l.REGIME_KEY
    LEFT JOIN norm_coarse nc
        ON nc.ENTITY_TYPE = l.ENTITY_TYPE AND nc.ENTITY = l.ENTITY AND nc.MONTH = l.MONTH
        AND nc.REGIME_KEY = l.REGIME_KEY
    LEFT JOIN GRIDWATCH.DW.FACT_LIVE_ALERT a
        ON a.ENTITY_TYPE = l.ENTITY_TYPE AND a.ENTITY = l.ENTITY
        AND a.HOUR_START_UTC = l.HOUR_START_UTC
)
SELECT
    j.ENTITY_TYPE,
    j.ENTITY,
    j.ENTITY_NAME,
    j.HOUR_START_UTC,
    j.ACTUAL_MW,
    j.FORECAST_MW,
    j.ERROR_MW,
    j.ABS_PCT_ERROR,
    j.NORM_P90,
    j.ABS_PCT_ERROR / NULLIF(j.NORM_P90, 0) AS RATIO,
    j.IS_ALERT,
    CASE WHEN NOT j.IS_ALERT THEN NULL
         WHEN j.ABS_PCT_ERROR / NULLIF(j.NORM_P90, 0) >= :alert_ratio THEN 'alert'
         ELSE 'elevated' END AS SEVERITY,
    COALESCE(j.ABS_PCT_ERROR > j.NORM_P90 AND NOT j.IS_OUTLIER, FALSE) AS IS_OVER_NORM,
    j.TEMP_ACTUAL_F,
    j.REGIME_KEY,
    j.FIRST_ALERTED_UTC,
    w.LAST_ACTUAL_UTC
FROM judged j
CROSS JOIN win w
WHERE (:entity_type IS NULL OR j.ENTITY_TYPE = :entity_type)
ORDER BY j.ENTITY_TYPE, j.ENTITY, j.HOUR_START_UTC
