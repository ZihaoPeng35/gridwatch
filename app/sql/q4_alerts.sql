-- Q4 Now: the hours the stream flagged in the last :hours hours, with their severity.
-- Grain of the result: one row per flagged (entity type, entity, UTC hour), newest first.
-- Binds: :hours         window length in hours, ending at the newest flagged hour
--        :alert_ratio   RATIO from which a flagged hour is an 'alert' (app: 1.5)
-- Why it is correct:
-- * FACT_LIVE_ALERT is keyed by (ENTITY_TYPE, ENTITY, HOUR_START_UTC), so each row is one alert;
--   the joins to DIM_BA (latest version by code, IS_LATEST: one row per code, so a retired BA
--   keeps its name) and DIM_TEMP_REGIME are many-to-one, and both
--   are LEFT JOINs so a zone alert (no BA) or an hour without a regime is still listed.
-- * The window is anchored on the newest alert, not the wall clock, so a recorded demo after
--   shutdown still shows the last live window. RATIO > 1 means worse than the p90 norm.
-- * Two tiers: every row beat its p90 norm (the stream's rule) = 'elevated'; RATIO >=
--   :alert_ratio = 'alert'. RATIO is stored by the stream, so the tier needs no recompute.
-- * ALERT_RANK ranks alerts by RATIO within each entity type (window function).
WITH last_alert AS (
    SELECT MAX(a.HOUR_START_UTC) AS LAST_UTC
    FROM GRIDWATCH.DW.FACT_LIVE_ALERT a
)
SELECT
    a.ENTITY_TYPE,
    a.ENTITY,
    COALESCE(b.BA_NAME, a.ENTITY) AS ENTITY_NAME,
    a.HOUR_START_UTC,
    a.ABS_PCT_ERROR,
    a.NORM_P90,
    a.RATIO,
    CASE WHEN a.RATIO >= :alert_ratio THEN 'alert' ELSE 'elevated' END AS SEVERITY,
    a.TEMP_ACTUAL_F,
    a.REGIME_KEY,
    r.LABEL AS REGIME_LABEL,
    a.FIRST_ALERTED_UTC,
    a.UPDATED_UTC,
    RANK() OVER (PARTITION BY a.ENTITY_TYPE ORDER BY a.RATIO DESC) AS ALERT_RANK
FROM GRIDWATCH.DW.FACT_LIVE_ALERT a
CROSS JOIN last_alert la
LEFT JOIN GRIDWATCH.DW.DIM_BA b
    ON a.ENTITY_TYPE = 'ba' AND b.BA_CODE = a.ENTITY AND b.IS_LATEST AND b.BA_SK > 0
LEFT JOIN GRIDWATCH.DW.DIM_TEMP_REGIME r ON r.REGIME_KEY = a.REGIME_KEY
WHERE a.HOUR_START_UTC > DATEADD(hour, -(:hours), la.LAST_UTC)
ORDER BY a.HOUR_START_UTC DESC, a.RATIO DESC
