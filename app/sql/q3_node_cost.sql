-- Q3 Cost, nodal (optional, trimmable): which price nodes move most when New York misses?
-- Grain of the result: one row per price node (natural PTID), top :limit_nodes by price spread.
-- Binds: :start_date, :end_date   local (ET) dates YYYY-MM-DD (inclusive)
--        :limit_nodes             how many nodes to return
-- Why it is correct:
-- * System miss hours come from EIA-930 (BA NYIS, FACT_BA_HOUR): APE above NYIS's own p90 over
--   the window. Node prices come from NYISO (FACT_NODE_PRICE_HOUR, RT LBMP averaged per hour).
--   The cross-source join is on HOUR_START_UTC, one system hour to one node hour.
-- * Nodes are grouped on the fact's natural PTID with the CURRENT DIM_PRICE_NODE name (fallback:
--   the name in the fact), so a renamed node (SCD2) stays one row.
-- * SPREAD = average RT LBMP in miss hours minus in normal hours; CONGESTION_SPREAD does the same
--   for the congestion component (NYISO signs congestion opposite to LMP = energy + cong + loss,
--   so read its sign with care). QUALIFY keeps the top nodes by |SPREAD|.
WITH sys AS (
    SELECT
        f.HOUR_START_UTC,
        f.ABS_PCT_ERROR,
        PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY f.ABS_PCT_ERROR) OVER () AS SYS_P90
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    JOIN GRIDWATCH.DW.DIM_DATE d ON d.DATE_KEY = f.DATE_KEY
    WHERE f.BA_CODE = 'NYIS'
      AND d.DATE BETWEEN TO_DATE(:start_date) AND TO_DATE(:end_date)
      AND f.ABS_PCT_ERROR IS NOT NULL
      AND NOT COALESCE(f.IS_OUTLIER, FALSE)
),
node_hours AS (
    SELECT
        p.PTID,
        COALESCE(cur.NODE_NAME, p.NAME) AS NODE_NAME,
        cur.LEVEL,
        p.RT_LBMP_AVG,
        p.RT_MCC_AVG,
        IFF(s.ABS_PCT_ERROR > s.SYS_P90, 1, 0) AS IS_MISS
    FROM GRIDWATCH.DW.FACT_NODE_PRICE_HOUR p
    LEFT JOIN GRIDWATCH.DW.DIM_PRICE_NODE cur
        ON cur.PTID = p.PTID AND cur.IS_CURRENT AND cur.NODE_SK > 0
    JOIN sys s ON s.HOUR_START_UTC = p.HOUR_START_UTC
    WHERE p.RT_LBMP_AVG IS NOT NULL
)
SELECT
    PTID,
    NODE_NAME,
    LEVEL,
    SUM(IS_MISS) AS N_MISS_HOURS,
    SUM(1 - IS_MISS) AS N_NORMAL_HOURS,
    AVG(IFF(IS_MISS = 1, RT_LBMP_AVG, NULL)) AS AVG_RT_MISS,
    AVG(IFF(IS_MISS = 0, RT_LBMP_AVG, NULL)) AS AVG_RT_NORMAL,
    AVG(IFF(IS_MISS = 1, RT_LBMP_AVG, NULL)) - AVG(IFF(IS_MISS = 0, RT_LBMP_AVG, NULL)) AS SPREAD,
    AVG(IFF(IS_MISS = 1, RT_MCC_AVG, NULL)) - AVG(IFF(IS_MISS = 0, RT_MCC_AVG, NULL))
        AS CONGESTION_SPREAD
FROM node_hours
GROUP BY PTID, NODE_NAME, LEVEL
HAVING SUM(IS_MISS) > 0 AND SUM(1 - IS_MISS) > 0
QUALIFY ROW_NUMBER() OVER (
    ORDER BY ABS(AVG(IFF(IS_MISS = 1, RT_LBMP_AVG, NULL)) - AVG(IFF(IS_MISS = 0, RT_LBMP_AVG, NULL)))
    DESC
) <= :limit_nodes
ORDER BY ABS(SPREAD) DESC, PTID
