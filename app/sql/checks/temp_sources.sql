-- Check (EDA): station observation vs reanalysis, per BA. How far apart are the two "actuals"?
-- Grain of the result: one row per BA (natural BA_CODE) with at least one hour that has both.
-- Binds: none
-- Why it is correct:
-- * TEMP_ACTUAL_F is NOAA ISD (population-weighted stations) and drives REGIME_KEY (Q1/Q4);
--   TEMP_ERA5_F is ERA5 reanalysis (gridded) and is the actual Q2 compares the GFS forecast with.
--   DIFF_F = station - ERA5 for the same BA x hour; a mean far from 0 is the station-vs-grid
--   offset that Q2 avoids by measuring forecast - ERA5 (grid vs grid).
-- * COUNT(col) counts non-null values, so N_STATION, N_ERA5 and N_BOTH show each source's
--   coverage; MEAN/STDDEV/CORR use only the N_BOTH paired hours (nulls are ignored, not zeroed).
-- * STDDEV is the sample standard deviation; CORR near 1 means the two series move together and
--   differ mainly by a level offset.
WITH base AS (
    SELECT
        f.BA_CODE,
        COALESCE(cur.BA_NAME, f.BA_CODE) AS BA_NAME,
        f.TEMP_ACTUAL_F,
        f.TEMP_ERA5_F,
        f.TEMP_ACTUAL_F - f.TEMP_ERA5_F AS DIFF_F
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    LEFT JOIN GRIDWATCH.DW.DIM_BA cur
        ON cur.BA_CODE = f.BA_CODE AND cur.IS_CURRENT AND cur.BA_SK > 0
    WHERE NOT COALESCE(cur.IS_REGION, FALSE)
)
SELECT
    BA_CODE,
    BA_NAME,
    COUNT(*) AS N_HOURS,
    COUNT(TEMP_ACTUAL_F) AS N_STATION,
    COUNT(TEMP_ERA5_F) AS N_ERA5,
    COUNT(DIFF_F) AS N_BOTH,
    AVG(DIFF_F) AS MEAN_DIFF_F,
    STDDEV(DIFF_F) AS STDDEV_DIFF_F,
    AVG(ABS(DIFF_F)) AS MEAN_ABS_DIFF_F,
    CORR(TEMP_ACTUAL_F, TEMP_ERA5_F) AS CORR_STATION_ERA5
FROM base
GROUP BY BA_CODE, BA_NAME
HAVING COUNT(DIFF_F) > 0
ORDER BY ABS(AVG(DIFF_F)) DESC NULLS LAST, BA_CODE
