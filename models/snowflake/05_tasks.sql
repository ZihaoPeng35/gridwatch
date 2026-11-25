-- GridWatch: scheduled load. Re-runnable (CREATE OR REPLACE TASK always leaves it SUSPENDED).
-- Template variable TASK_SCHEDULE (default '15 MINUTE'; e.g. '60 MINUTE' or 'USING CRON 5 * * * * UTC').
--
-- Cost: every run resumes GRIDWATCH_WH (XSMALL = 1 credit/h, 60 s minimum, then AUTO_SUSPEND 60 s),
-- so one run costs about 2 warehouse-minutes = ~0.033 credits even when there is nothing to load.
--   every 15 min  -> ~96 runs/day  -> ~3.2 credits/day
--   every 60 min  -> ~24 runs/day  -> ~0.8 credits/day
-- Resume it only for the live window (recording), then suspend it again (99_teardown.sql).
--
-- Resume (needs EXECUTE TASK, granted in 00_bootstrap.sql):
--   ALTER TASK GRIDWATCH.OPS.LOAD_ALL_TASK RESUME;
--   EXECUTE TASK GRIDWATCH.OPS.LOAD_ALL_TASK;          -- one run now, without waiting
--   SELECT * FROM TABLE(GRIDWATCH.INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'LOAD_ALL_TASK'))
--   ORDER BY SCHEDULED_TIME DESC LIMIT 20;
-- Suspend:
--   ALTER TASK GRIDWATCH.OPS.LOAD_ALL_TASK SUSPEND;
USE ROLE GRIDWATCH_LOADER;
USE WAREHOUSE GRIDWATCH_WH;
USE DATABASE GRIDWATCH;

CREATE OR REPLACE TASK GRIDWATCH.OPS.LOAD_ALL_TASK
  WAREHOUSE = GRIDWATCH_WH
  SCHEDULE = '{{TASK_SCHEDULE}}'
  TIMEZONE = 'UTC'
  USER_TASK_TIMEOUT_MS = 1800000
  SUSPEND_TASK_AFTER_NUM_FAILURES = 3
  ALLOW_OVERLAPPING_EXECUTION = FALSE
  COMMENT = 'GridWatch: CALL OPS.LOAD_ALL() (reference + Gold exports -> DW). Created SUSPENDED; ALTER TASK GRIDWATCH.OPS.LOAD_ALL_TASK RESUME to start.'
AS
  CALL GRIDWATCH.OPS.LOAD_ALL();

SHOW TASKS LIKE 'LOAD_ALL_TASK' IN SCHEMA GRIDWATCH.OPS;  -- state = suspended
