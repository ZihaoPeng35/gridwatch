-- Q1 Where & when: which balancing authorities miss their day-ahead forecast the most?
-- Grain of the result: one row per BA (natural BA_CODE), labelled with the LATEST DIM_BA version.
-- Binds: :start_date, :end_date   local dates YYYY-MM-DD (inclusive)
--        :season                  NULL = all, else winter | spring | summer | fall
--        :local_hour              NULL = all, else 0-23 (local hour of the hour start)
--        :regime_key              NULL = all, else 1-7 (DIM_TEMP_REGIME)
--        :min_hours               smallest sample a BA needs to be ranked
-- Why it is correct:
-- * Grouping is on the fact's natural key BA_CODE, so a BA whose attributes changed (SCD2: several
--   DIM_BA versions, several BA_SK values) stays ONE row; labels come from the LATEST version
--   (IS_LATEST: the current one, or the last closed one of a retired BA, so a retired BA keeps
--   its name and region). That LEFT JOIN is many-to-one (one IS_LATEST row per code, checked by
--   checks/key_uniqueness.sql) and skips the unknown member (BA_SK = -1).
-- * Outlier hours (abs_pct_error > 0.5) and dq_suspect BAs are excluded, as the contract says.
--   COALESCE treats a missing flag as "not flagged" instead of silently dropping the row.
-- * Median and p90 come from PERCENTILE_CONT ... WITHIN GROUP over hours, so one bad hour cannot
--   move them the way it moves a mean. Bias is energy-weighted: sum(error) / sum(demand).
-- * RANK / NTILE are computed after aggregation, over the ranked BAs only.
WITH base AS (
    SELECT
        f.BA_CODE,
        COALESCE(cur.BA_NAME, f.BA_CODE) AS BA_NAME,
        cur.REGION_CODE,
        f.ABS_PCT_ERROR,
        f.ERROR_MW,
        f.DEMAND_MW
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    LEFT JOIN GRIDWATCH.DW.DIM_BA cur
        ON cur.BA_CODE = f.BA_CODE AND cur.IS_LATEST AND cur.BA_SK > 0
    JOIN GRIDWATCH.DW.DIM_DATE d ON d.DATE_KEY = f.DATE_KEY
    WHERE d.DATE BETWEEN TO_DATE(:start_date) AND TO_DATE(:end_date)
      AND f.ABS_PCT_ERROR IS NOT NULL
      AND NOT COALESCE(f.IS_OUTLIER, FALSE)
      AND NOT COALESCE(f.DQ_SUSPECT, FALSE)
      AND NOT COALESCE(cur.IS_REGION, FALSE)
      AND (:season IS NULL OR LOWER(d.SEASON) = LOWER(:season))
      AND (:local_hour IS NULL OR f.HOUR_KEY = :local_hour)
      AND (:regime_key IS NULL OR f.REGIME_KEY = :regime_key)
),
per_ba AS (
    SELECT
        BA_CODE,
        BA_NAME,
        REGION_CODE,
        COUNT(*) AS N_HOURS,
        PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY ABS_PCT_ERROR) AS MEDIAN_APE,
        PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY ABS_PCT_ERROR) AS P90_APE,
        AVG(ABS_PCT_ERROR) AS MAPE,
        SUM(ERROR_MW) / NULLIF(SUM(DEMAND_MW), 0) AS BIAS_PCT
    FROM base
    GROUP BY BA_CODE, BA_NAME, REGION_CODE
    HAVING COUNT(*) >= :min_hours
)
SELECT
    BA_CODE,
    BA_NAME,
    REGION_CODE,
    N_HOURS,
    MEDIAN_APE,
    P90_APE,
    MAPE,
    BIAS_PCT,
    RANK() OVER (ORDER BY MEDIAN_APE DESC) AS RANK_MEDIAN,
    RANK() OVER (ORDER BY P90_APE DESC) AS RANK_P90,
    NTILE(4) OVER (ORDER BY MEDIAN_APE DESC) AS QUARTILE,
    MEDIAN_APE / NULLIF(MEDIAN(MEDIAN_APE) OVER (), 0) AS VS_PEER_MEDIAN
FROM per_ba
ORDER BY RANK_MEDIAN, BA_CODE
