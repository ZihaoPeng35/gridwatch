-- Q1 NY detail: how much worse do NYISO zones miss than the NYISO system? (EIA x NYISO)
-- Grain of the result: one row per NYISO load zone.
-- Binds: :start_date, :end_date   local (ET) dates YYYY-MM-DD (inclusive)
-- Why it is correct:
-- * Cross-source join on HOUR_START_UTC: zone hours come from NYISO (FACT_NYISO_ZONE_HOUR: pal
--   actuals vs isolf day-ahead forecast), the system hour from EIA-930 (FACT_BA_HOUR, BA NYIS).
--   Both facts are keyed by the UTC hour start, so it is one zone-hour to one system-hour.
-- * The inner join keeps only hours where BOTH sources have a valid pair, so the zone MAPE and the
--   system MAPE are measured over exactly the same hours (like for like).
-- * A second system view, the sum of the zones, re-derives the system error from NYISO's own data;
--   SYSTEM_MAPE_ZONESUM close to SYSTEM_MAPE_EIA is evidence the two sources agree.
-- * Outliers (> 50 %) are excluded on both sides; a NYISO total row, if present, is not a zone.
WITH sys AS (
    SELECT f.HOUR_START_UTC, f.ABS_PCT_ERROR AS SYS_APE
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    WHERE f.BA_CODE = 'NYIS'
      AND f.ABS_PCT_ERROR IS NOT NULL
      AND NOT COALESCE(f.IS_OUTLIER, FALSE)
),
zone_all AS (
    SELECT
        f.ZONE AS ZONE_NAME,
        f.HOUR_START_UTC,
        f.ACTUAL_MW,
        f.DA_FORECAST_MW,
        f.ERROR_MW,
        f.ABS_PCT_ERROR
    FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR f
    JOIN GRIDWATCH.DW.DIM_DATE d ON d.DATE_KEY = f.DATE_KEY
    WHERE d.DATE BETWEEN TO_DATE(:start_date) AND TO_DATE(:end_date)
      AND f.ZONE <> 'NYISO'
),
zone AS (
    SELECT za.*
    FROM zone_all za
    WHERE za.ABS_PCT_ERROR IS NOT NULL
      AND za.ABS_PCT_ERROR <= 0.5
),
-- The zone sum only counts for hours where every zone seen in the window reported both sides.
zone_sum AS (
    SELECT
        za.HOUR_START_UTC,
        ABS(SUM(za.DA_FORECAST_MW) - SUM(za.ACTUAL_MW)) / NULLIF(SUM(za.ACTUAL_MW), 0) AS ZSUM_APE
    FROM zone_all za
    WHERE za.ACTUAL_MW IS NOT NULL AND za.DA_FORECAST_MW IS NOT NULL
    GROUP BY za.HOUR_START_UTC
    HAVING COUNT(*) = (SELECT COUNT(DISTINCT zc.ZONE_NAME) FROM zone_all zc)
),
joined AS (
    SELECT
        zn.ZONE_NAME,
        zn.ACTUAL_MW,
        zn.ERROR_MW,
        zn.ABS_PCT_ERROR,
        s.SYS_APE,
        zs.ZSUM_APE
    FROM zone zn
    JOIN sys s ON s.HOUR_START_UTC = zn.HOUR_START_UTC
    LEFT JOIN zone_sum zs ON zs.HOUR_START_UTC = zn.HOUR_START_UTC
),
per_zone AS (
    SELECT
        ZONE_NAME,
        COUNT(*) AS N_HOURS,
        AVG(ABS_PCT_ERROR) AS MAPE,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY ABS_PCT_ERROR) AS MEDIAN_APE,
        PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY ABS_PCT_ERROR) AS P90_APE,
        SUM(ERROR_MW) / NULLIF(SUM(ACTUAL_MW), 0) AS BIAS_PCT,
        AVG(SYS_APE) AS SYSTEM_MAPE_EIA,
        AVG(ZSUM_APE) AS SYSTEM_MAPE_ZONESUM
    FROM joined
    GROUP BY ZONE_NAME
)
SELECT
    ZONE_NAME,
    N_HOURS,
    MAPE,
    MEDIAN_APE,
    P90_APE,
    BIAS_PCT,
    SYSTEM_MAPE_EIA,
    SYSTEM_MAPE_ZONESUM,
    MAPE / NULLIF(SYSTEM_MAPE_EIA, 0) AS RATIO_TO_SYSTEM,
    RANK() OVER (ORDER BY MAPE DESC) AS RANK_MAPE
FROM per_zone
ORDER BY RANK_MAPE, ZONE_NAME
