-- Overview: headline numbers for the landing page.
-- Grain of the result: exactly one row.
-- Binds: :alert_ratio   RATIO from which a flagged live hour is an 'alert' (app: 1.5)
-- Why it is correct:
-- * Each KPI is an independent scalar subquery over one fact, so no join can multiply rows.
-- * MEDIAN_APE uses the same filters as the Q1 ranking (no outliers, no dq_suspect BAs).
-- * ALERTS_LAST_24H / ELEVATED_LAST_24H split the stream's flagged hours of the last 24 h (of
--   data) at :alert_ratio, the same two tiers as the Q4 page.
-- * Freshness (LAST_HOUR_UTC, LAST_BATCH_UTC, LAST_LAG_SECONDS) is read from the data itself, so
--   the page says how old the numbers are instead of implying they are live.
SELECT
    (SELECT COUNT(DISTINCT f.BA_CODE)
     FROM GRIDWATCH.DW.FACT_BA_HOUR f) AS N_BAS,
    (SELECT COUNT(*) FROM GRIDWATCH.DW.FACT_BA_HOUR) AS N_BA_HOURS,
    (SELECT MIN(f.HOUR_START_UTC) FROM GRIDWATCH.DW.FACT_BA_HOUR f) AS FIRST_HOUR_UTC,
    (SELECT MAX(f.HOUR_START_UTC) FROM GRIDWATCH.DW.FACT_BA_HOUR f
     WHERE f.DEMAND_MW IS NOT NULL) AS LAST_HOUR_UTC,
    (SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.ABS_PCT_ERROR)
     FROM GRIDWATCH.DW.FACT_BA_HOUR f
     WHERE f.ABS_PCT_ERROR IS NOT NULL
       AND NOT COALESCE(f.IS_OUTLIER, FALSE)
       AND NOT COALESCE(f.DQ_SUSPECT, FALSE)) AS MEDIAN_APE,
    (SELECT COUNT(DISTINCT f.BA_CODE)
     FROM GRIDWATCH.DW.FACT_BA_HOUR f
     WHERE f.DQ_SUSPECT) AS N_DQ_SUSPECT_BAS,
    (SELECT COUNT(*) FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR) AS N_ZONE_HOURS,
    (SELECT COUNT(*) FROM GRIDWATCH.DW.FACT_LIVE_ALERT a
     WHERE a.RATIO >= :alert_ratio
       AND a.HOUR_START_UTC > (SELECT DATEADD(hour, -24, MAX(a2.HOUR_START_UTC))
                               FROM GRIDWATCH.DW.FACT_LIVE_ALERT a2)) AS ALERTS_LAST_24H,
    (SELECT COUNT(*) FROM GRIDWATCH.DW.FACT_LIVE_ALERT a
     WHERE NOT COALESCE(a.RATIO >= :alert_ratio, FALSE)
       AND a.HOUR_START_UTC > (SELECT DATEADD(hour, -24, MAX(a2.HOUR_START_UTC))
                               FROM GRIDWATCH.DW.FACT_LIVE_ALERT a2)) AS ELEVATED_LAST_24H,
    (SELECT MAX(s.PROCESSED_UTC) FROM GRIDWATCH.DW.FACT_STREAM_BATCH s) AS LAST_BATCH_UTC,
    (SELECT MAX_BY(s.LAG_SECONDS, s.PROCESSED_UTC)
     FROM GRIDWATCH.DW.FACT_STREAM_BATCH s) AS LAST_LAG_SECONDS
