-- GridWatch teardown: stop everything that can spend credits. Safe to re-run.
-- Run as GRIDWATCH_LOADER:  python models/snowflake/deploy.py apply --files 99
-- Data stays (storage is a few cents per month); the DROP section at the end is commented out.
USE ROLE GRIDWATCH_LOADER;
USE DATABASE GRIDWATCH;

ALTER TASK IF EXISTS GRIDWATCH.OPS.LOAD_ALL_TASK SUSPEND;

-- ALTER WAREHOUSE ... SUSPEND fails when it is already suspended; that is fine here.
EXECUTE IMMEDIATE $$
BEGIN
  ALTER WAREHOUSE GRIDWATCH_WH SUSPEND;
  RETURN 'GRIDWATCH_WH suspended';
EXCEPTION
  WHEN STATEMENT_ERROR THEN
    RETURN 'GRIDWATCH_WH was not running: ' || SQLERRM;
END;
$$;

SHOW TASKS LIKE 'LOAD_ALL_TASK' IN SCHEMA GRIDWATCH.OPS;  -- state = suspended
SHOW WAREHOUSES LIKE 'GRIDWATCH_WH';                      -- state = SUSPENDED

-- Optional, as ACCOUNTADMIN: stop the warehouse from waking up again (Streamlit / MCP would
-- otherwise resume it on the next query). Undo with AUTO_RESUME = TRUE.
-- USE ROLE ACCOUNTADMIN;
-- ALTER WAREHOUSE GRIDWATCH_WH SET AUTO_RESUME = FALSE;

-- Optional, irreversible: drop everything (export docs/evidence/ first!). As ACCOUNTADMIN:
-- DROP TASK IF EXISTS GRIDWATCH.OPS.LOAD_ALL_TASK;
-- DROP DATABASE IF EXISTS GRIDWATCH;
-- DROP STORAGE INTEGRATION IF EXISTS GRIDWATCH_GCS;
-- DROP WAREHOUSE IF EXISTS GRIDWATCH_WH;
-- DROP RESOURCE MONITOR IF EXISTS GRIDWATCH_RM;
-- DROP USER IF EXISTS GRIDWATCH_LOADER_SVC;
-- DROP USER IF EXISTS GRIDWATCH_RO_SVC;
-- DROP ROLE IF EXISTS GRIDWATCH_RO;
-- DROP ROLE IF EXISTS GRIDWATCH_LOADER;
