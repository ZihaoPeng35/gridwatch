-- Q3 Cost: in New York, what does a forecast miss cost? DA vs RT price gap by zone.
-- Grain of the result: one row per NYISO zone.
-- Binds: :start_date, :end_date   local (ET) dates YYYY-MM-DD (inclusive)
-- Why it is correct:
-- * RT_MINUS_DA (Gold) = hourly mean of the 5-min real-time LBMP minus the day-ahead LBMP of the
--   same zone and hour, so it is the $/MWh penalty for energy bought or sold in real time.
-- * A zone "miss hour" is APE above that zone's p90 over the selected window, computed with
--   PERCENTILE_CONT ... OVER (PARTITION BY zone). Zones have no month x hour x regime norm in the
--   contract (and only a short live history), so the zone's own p90 is the comparable bar.
-- * Cost proxy per hour = |error_mw| x |rt_minus_da| x 1 h, in dollars: the mis-forecast energy
--   re-priced at the gap. Summed for miss hours and for normal hours separately; dividing by the
--   hour counts gives a per-hour comparison that does not depend on how many hours each group has.
-- * Under-forecast miss hours (error_mw < 0: the zone needed more than planned) are where the
--   real-time price should be ABOVE day-ahead; AVG_GAP_UNDER_MISS checks that intuition.
-- * Hours without both prices or without a valid APE are excluded; outliers (> 50 %) too.
WITH base AS (
    SELECT
        f.ZONE AS ZONE_NAME,
        f.ERROR_MW,
        f.ABS_PCT_ERROR,
        f.RT_MINUS_DA,
        PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY f.ABS_PCT_ERROR)
            OVER (PARTITION BY f.ZONE) AS ZONE_P90
    FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR f
    JOIN GRIDWATCH.DW.DIM_DATE d ON d.DATE_KEY = f.DATE_KEY
    WHERE d.DATE BETWEEN TO_DATE(:start_date) AND TO_DATE(:end_date)
      AND f.ZONE <> 'NYISO'
      AND f.ABS_PCT_ERROR IS NOT NULL
      AND f.ABS_PCT_ERROR <= 0.5
      AND f.RT_MINUS_DA IS NOT NULL
),
flagged AS (
    SELECT
        ZONE_NAME,
        ZONE_P90,
        ERROR_MW,
        RT_MINUS_DA,
        ABS(ERROR_MW) * ABS(RT_MINUS_DA) AS COST_USD,
        IFF(ABS_PCT_ERROR > ZONE_P90, 1, 0) AS IS_MISS
    FROM base
)
SELECT
    ZONE_NAME,
    MAX(ZONE_P90) AS MISS_THRESHOLD_APE,
    SUM(IS_MISS) AS N_MISS_HOURS,
    SUM(1 - IS_MISS) AS N_NORMAL_HOURS,
    AVG(IFF(IS_MISS = 1, RT_MINUS_DA, NULL)) AS AVG_GAP_MISS,
    AVG(IFF(IS_MISS = 0, RT_MINUS_DA, NULL)) AS AVG_GAP_NORMAL,
    AVG(IFF(IS_MISS = 1, ABS(RT_MINUS_DA), NULL)) AS AVG_ABS_GAP_MISS,
    AVG(IFF(IS_MISS = 0, ABS(RT_MINUS_DA), NULL)) AS AVG_ABS_GAP_NORMAL,
    AVG(IFF(IS_MISS = 1 AND ERROR_MW < 0, RT_MINUS_DA, NULL)) AS AVG_GAP_UNDER_MISS,
    AVG(IFF(IS_MISS = 1 AND ERROR_MW > 0, RT_MINUS_DA, NULL)) AS AVG_GAP_OVER_MISS,
    SUM(IFF(IS_MISS = 1, COST_USD, 0)) AS COST_USD_MISS,
    SUM(IFF(IS_MISS = 0, COST_USD, 0)) AS COST_USD_NORMAL,
    SUM(IFF(IS_MISS = 1, COST_USD, 0)) / NULLIF(SUM(IS_MISS), 0) AS COST_PER_MISS_HOUR,
    SUM(IFF(IS_MISS = 0, COST_USD, 0)) / NULLIF(SUM(1 - IS_MISS), 0) AS COST_PER_NORMAL_HOUR
FROM flagged
GROUP BY ZONE_NAME
ORDER BY COST_USD_MISS DESC, ZONE_NAME
