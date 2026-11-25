-- Q1 Where & when: is a BA getting better or worse? Rolling 30-day and 12-month MAPE.
-- Grain of the result: one row per local calendar date, for one BA.
-- Binds: :ba_code                 BA_CODE (natural key)
--        :start_date, :end_date   local dates YYYY-MM-DD (inclusive)
-- Why it is correct:
-- * The date spine is DIM_DATE, LEFT JOINed to the BA's daily sums, so every calendar day is a
--   row even when the BA reported nothing. "ROWS BETWEEN 29 PRECEDING" is therefore exactly
--   30 calendar days (364 PRECEDING = 365 days), not 30 reported days.
-- * Rolling MAPE is hour-weighted: SUM(sum of APE) / SUM(hours) over the frame, not an average of
--   daily averages, so a day with 3 valid hours does not weigh as much as one with 24.
-- * The first 29 (364) days of the range have a shorter frame; trim the chart start if needed.
WITH daily AS (
    SELECT
        f.DATE_KEY,
        COUNT(*) AS N_HOURS,
        SUM(f.ABS_PCT_ERROR) AS SUM_APE
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    WHERE f.BA_CODE = :ba_code
      AND f.ABS_PCT_ERROR IS NOT NULL
      AND NOT COALESCE(f.IS_OUTLIER, FALSE)
    GROUP BY f.DATE_KEY
),
spine AS (
    SELECT d.DATE_KEY, d.DATE
    FROM GRIDWATCH.DW.DIM_DATE d
    WHERE d.DATE BETWEEN TO_DATE(:start_date) AND TO_DATE(:end_date)
)
SELECT
    s.DATE,
    COALESCE(x.N_HOURS, 0) AS N_HOURS,
    x.SUM_APE / NULLIF(x.N_HOURS, 0) AS DAILY_MAPE,
    SUM(x.SUM_APE) OVER (ORDER BY s.DATE ROWS BETWEEN 29 PRECEDING AND CURRENT ROW)
    / NULLIF(SUM(x.N_HOURS) OVER (ORDER BY s.DATE ROWS BETWEEN 29 PRECEDING AND CURRENT ROW), 0)
        AS ROLLING_30D_MAPE,
    SUM(x.SUM_APE) OVER (ORDER BY s.DATE ROWS BETWEEN 364 PRECEDING AND CURRENT ROW)
    / NULLIF(SUM(x.N_HOURS) OVER (ORDER BY s.DATE ROWS BETWEEN 364 PRECEDING AND CURRENT ROW), 0)
        AS ROLLING_12M_MAPE
FROM spine s
LEFT JOIN daily x ON x.DATE_KEY = s.DATE_KEY
ORDER BY s.DATE
