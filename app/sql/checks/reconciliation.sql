-- Check: the latest result of every source-vs-warehouse reconciliation check (stage 3 writes them).
-- Grain of the result: one row per CHECK_NAME (its most recent run).
-- Binds: none
-- Why it is correct:
-- * OPS.RECONCILIATION keeps every run; QUALIFY ROW_NUMBER() per check, newest CHECKED_AT first,
--   keeps exactly the latest one, so an old failure that was fixed does not show as current.
-- * SOURCE_VALUE comes from the Gold export manifest (row counts, sums), WAREHOUSE_VALUE from
--   Snowflake after the MERGE; DIFF and PASSED are as stored, N_RUNS shows the history depth.
SELECT
    r.CHECK_NAME,
    r.RUN_ID,
    r.SOURCE_VALUE,
    r.WAREHOUSE_VALUE,
    r.DIFF,
    r.PASSED,
    r.CHECKED_AT,
    COUNT(*) OVER (PARTITION BY r.CHECK_NAME) AS N_RUNS
FROM GRIDWATCH.OPS.RECONCILIATION r
QUALIFY ROW_NUMBER() OVER (PARTITION BY r.CHECK_NAME ORDER BY r.CHECKED_AT DESC) = 1
ORDER BY r.PASSED, r.CHECK_NAME
