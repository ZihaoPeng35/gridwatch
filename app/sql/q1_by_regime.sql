-- Q1 Where & when: how does the miss change with temperature (regime x season)?
-- Grain of the result: one row per temperature regime x season.
-- Binds: :start_date, :end_date   local dates YYYY-MM-DD (inclusive)
--        :ba_code                 NULL = all ranked BAs pooled, else one BA
-- Why it is correct:
-- * REGIME_KEY on the fact is derived from the hour's actual temperature with the contract bands
--   (<20, 20-35, ... >=90 F); the join to DIM_TEMP_REGIME only adds the label (many-to-one).
-- * Hours without a temperature (no regime) drop out of the inner join instead of being lumped
--   into a band.
-- * SHARE_OF_HOURS is a window SUM per season, so the shares of one season add up to 1.
WITH cells AS (
    SELECT
        r.REGIME_KEY,
        r.LABEL AS REGIME_LABEL,
        LOWER(d.SEASON) AS SEASON,
        COUNT(*) AS N_HOURS,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.ABS_PCT_ERROR) AS MEDIAN_APE,
        PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY f.ABS_PCT_ERROR) AS P90_APE
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    JOIN GRIDWATCH.DW.DIM_DATE d ON d.DATE_KEY = f.DATE_KEY
    JOIN GRIDWATCH.DW.DIM_TEMP_REGIME r ON r.REGIME_KEY = f.REGIME_KEY
    WHERE d.DATE BETWEEN TO_DATE(:start_date) AND TO_DATE(:end_date)
      AND f.ABS_PCT_ERROR IS NOT NULL
      AND NOT COALESCE(f.IS_OUTLIER, FALSE)
      AND NOT COALESCE(f.DQ_SUSPECT, FALSE)
      AND (:ba_code IS NULL OR f.BA_CODE = :ba_code)
    GROUP BY r.REGIME_KEY, r.LABEL, LOWER(d.SEASON)
)
SELECT
    REGIME_KEY,
    REGIME_LABEL,
    SEASON,
    N_HOURS,
    MEDIAN_APE,
    P90_APE,
    N_HOURS / SUM(N_HOURS) OVER (PARTITION BY SEASON) AS SHARE_OF_HOURS
FROM cells
ORDER BY SEASON, REGIME_KEY
