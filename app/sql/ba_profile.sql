-- BA profile: one BA's error by season, with its overall numbers on every row.
-- Grain of the result: one row per season for one BA, plus a season = 'all' row.
-- Binds: :ba_code   BA_CODE (natural key)
-- Why it is correct:
-- * GROUP BY GROUPING SETS ((season), ()) gives the per-season rows and the overall row from one
--   scan, so they are guaranteed to be computed from the same hours.
-- * Outlier hours are excluded from the error statistics but counted (N_OUTLIER_HOURS), and the
--   share of hours without a forecast is reported, so a thin or broken BA is visible.
-- * WORST_LOCAL_HOUR is the local hour with the highest mean APE in that season (MAX_BY).
WITH base AS (
    SELECT
        LOWER(d.SEASON) AS SEASON,
        f.HOUR_KEY,
        f.DEMAND_MW,
        f.FORECAST_MW,
        f.ERROR_MW,
        f.ABS_PCT_ERROR,
        COALESCE(f.IS_OUTLIER, FALSE) AS IS_OUTLIER,
        COALESCE(f.DQ_SUSPECT, FALSE) AS DQ_SUSPECT
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    JOIN GRIDWATCH.DW.DIM_DATE d ON d.DATE_KEY = f.DATE_KEY
    WHERE f.BA_CODE = :ba_code
),
by_hour AS (
    SELECT SEASON, HOUR_KEY, AVG(ABS_PCT_ERROR) AS MAPE_H
    FROM base
    WHERE ABS_PCT_ERROR IS NOT NULL AND NOT IS_OUTLIER
    GROUP BY SEASON, HOUR_KEY
),
worst AS (
    SELECT SEASON, MAX_BY(HOUR_KEY, MAPE_H) AS WORST_LOCAL_HOUR, MAX(MAPE_H) AS WORST_HOUR_MAPE
    FROM by_hour
    GROUP BY SEASON
),
stats AS (
    SELECT
        COALESCE(SEASON, 'all') AS SEASON,
        COUNT(*) AS N_HOURS,
        AVG(IFF(FORECAST_MW IS NULL, 1, 0)) AS SHARE_NO_FORECAST,
        SUM(IFF(IS_OUTLIER, 1, 0)) AS N_OUTLIER_HOURS,
        AVG(IFF(IS_OUTLIER, NULL, ABS_PCT_ERROR)) AS MAPE,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY IFF(IS_OUTLIER, NULL, ABS_PCT_ERROR))
            AS MEDIAN_APE,
        PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY IFF(IS_OUTLIER, NULL, ABS_PCT_ERROR)) AS P90_APE,
        SUM(IFF(IS_OUTLIER, NULL, ERROR_MW))
            / NULLIF(SUM(IFF(IS_OUTLIER OR ERROR_MW IS NULL, NULL, DEMAND_MW)), 0) AS BIAS_PCT,
        BOOLOR_AGG(DQ_SUSPECT) AS DQ_SUSPECT
    FROM base
    GROUP BY GROUPING SETS ((SEASON), ())
)
SELECT
    s.SEASON,
    s.N_HOURS,
    s.SHARE_NO_FORECAST,
    s.N_OUTLIER_HOURS,
    s.MAPE,
    s.MEDIAN_APE,
    s.P90_APE,
    s.BIAS_PCT,
    s.DQ_SUSPECT,
    w.WORST_LOCAL_HOUR,
    w.WORST_HOUR_MAPE
FROM stats s
LEFT JOIN worst w ON w.SEASON = s.SEASON
ORDER BY IFF(s.SEASON = 'all', 0, 1), s.SEASON
