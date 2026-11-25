-- Check: rows per year per fact vs the most rows that year could have.
-- Grain of the result: one row per fact table x UTC year.
-- Binds: none
-- Why it is correct:
-- * MAX_POSSIBLE_ROWS = entities x hours between the first and last hour that year. A
--   (entity, hour) fact can never exceed it, so COVERAGE_PCT > 1 would prove duplicate keys, and a
--   low value shows a hole (a BA that did not report, a missed backfill month).
-- * Years are UTC years of HOUR_START_UTC, independent of time zones, so every hour is in one year.
-- * DUPLICATE_KEYS counts rows minus distinct keys; it must be 0.
WITH ba AS (
    SELECT
        'FACT_BA_HOUR' AS TABLE_NAME,
        YEAR(f.HOUR_START_UTC) AS YEAR_UTC,
        COUNT(*) AS N_ROWS,
        COUNT(DISTINCT f.BA_CODE) AS N_ENTITIES,
        COUNT(DISTINCT f.BA_CODE, f.HOUR_START_UTC) AS N_KEYS,
        MIN(f.HOUR_START_UTC) AS FIRST_HOUR_UTC,
        MAX(f.HOUR_START_UTC) AS LAST_HOUR_UTC
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    GROUP BY YEAR(f.HOUR_START_UTC)
),
zone AS (
    SELECT
        'FACT_NYISO_ZONE_HOUR' AS TABLE_NAME,
        YEAR(f.HOUR_START_UTC) AS YEAR_UTC,
        COUNT(*) AS N_ROWS,
        COUNT(DISTINCT f.ZONE) AS N_ENTITIES,
        COUNT(DISTINCT f.ZONE, f.HOUR_START_UTC) AS N_KEYS,
        MIN(f.HOUR_START_UTC) AS FIRST_HOUR_UTC,
        MAX(f.HOUR_START_UTC) AS LAST_HOUR_UTC
    FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR f
    GROUP BY YEAR(f.HOUR_START_UTC)
),
u AS (
    SELECT * FROM ba
    UNION ALL
    SELECT * FROM zone
)
SELECT
    TABLE_NAME,
    YEAR_UTC,
    N_ROWS,
    N_ENTITIES,
    N_ENTITIES * (DATEDIFF(hour, FIRST_HOUR_UTC, LAST_HOUR_UTC) + 1) AS MAX_POSSIBLE_ROWS,
    N_ROWS / NULLIF(N_ENTITIES * (DATEDIFF(hour, FIRST_HOUR_UTC, LAST_HOUR_UTC) + 1), 0)
        AS COVERAGE_PCT,
    N_ROWS - N_KEYS AS DUPLICATE_KEYS,
    N_ROWS - N_KEYS = 0 AS PASSED
FROM u
ORDER BY TABLE_NAME, YEAR_UTC
