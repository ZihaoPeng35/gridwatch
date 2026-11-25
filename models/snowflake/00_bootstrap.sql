-- GridWatch Snowflake bootstrap. Run ONCE as ACCOUNTADMIN (Snowsight worksheet "Run All", or
-- `deploy.py render-bootstrap --out data/snowflake_bootstrap.sql` and paste the rendered file).
-- Safe to re-run: every CREATE is IF NOT EXISTS; ALTER/GRANT statements are idempotent.
--
-- Template variables in double braces below (filled by deploy.py):
--   LOADER_PUBLIC_KEY  body of ~/.snowflake/gridwatch_loader.pub (no BEGIN/END lines)
--   RO_PUBLIC_KEY      body of ~/.snowflake/gridwatch_ro.pub
--   CREDIT_QUOTA       monthly credit cap for the resource monitor (default 50)
--
-- What this creates and what it costs:
--   GRIDWATCH_WH   XSMALL = 1 credit/hour while running, billed per second (60 s minimum per
--                  resume). AUTO_SUSPEND = 60 s, INITIALLY_SUSPENDED: idle costs nothing.
--   GRIDWATCH_RM   resource monitor: notify at 75 %, suspend at 90 %, hard stop at 100 %.
--   Roles, users, database and schemas are free; storage is billed per TB-month (negligible here).
USE ROLE ACCOUNTADMIN;

-- All timestamps in GridWatch are UTC. Session TIMEZONE controls how TIMESTAMP_LTZ values
-- (e.g. METADATA$START_SCAN_TIME, CURRENT_TIMESTAMP) are cast to TIMESTAMP_NTZ, so pin it to UTC
-- for the whole (project-dedicated trial) account and again on the service users and the task.
ALTER ACCOUNT SET TIMEZONE = 'UTC';

-- ------------------------------------------------------------------ warehouse + cost guard
CREATE WAREHOUSE IF NOT EXISTS GRIDWATCH_WH
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  COMMENT = 'GridWatch loads, reconciliation and serving (XSMALL, suspends after 60 s idle)';
ALTER WAREHOUSE GRIDWATCH_WH SET WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE;

CREATE RESOURCE MONITOR IF NOT EXISTS GRIDWATCH_RM
  WITH CREDIT_QUOTA = {{CREDIT_QUOTA}}
  FREQUENCY = MONTHLY
  START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 75 PERCENT DO NOTIFY
           ON 90 PERCENT DO SUSPEND
           ON 100 PERCENT DO SUSPEND_IMMEDIATE;
ALTER RESOURCE MONITOR GRIDWATCH_RM SET CREDIT_QUOTA = {{CREDIT_QUOTA}};
ALTER WAREHOUSE GRIDWATCH_WH SET RESOURCE_MONITOR = GRIDWATCH_RM;

-- ------------------------------------------------------------------ roles
-- GRIDWATCH_LOADER owns every object and runs loads; GRIDWATCH_RO only reads DW + OPS.
-- Both roles roll up to SYSADMIN (Snowflake's recommended role hierarchy).
CREATE ROLE IF NOT EXISTS GRIDWATCH_LOADER COMMENT = 'GridWatch: owns GRIDWATCH objects, runs loads';
CREATE ROLE IF NOT EXISTS GRIDWATCH_RO COMMENT = 'GridWatch: read-only on DW and OPS (Streamlit, MCP)';
GRANT ROLE GRIDWATCH_LOADER TO ROLE SYSADMIN;
GRANT ROLE GRIDWATCH_RO TO ROLE GRIDWATCH_LOADER;

GRANT USAGE, OPERATE, MONITOR ON WAREHOUSE GRIDWATCH_WH TO ROLE GRIDWATCH_LOADER;
GRANT USAGE ON WAREHOUSE GRIDWATCH_WH TO ROLE GRIDWATCH_RO;
GRANT CREATE INTEGRATION ON ACCOUNT TO ROLE GRIDWATCH_LOADER;  -- 01_integration.sql (GCS)
GRANT EXECUTE TASK ON ACCOUNT TO ROLE GRIDWATCH_LOADER;        -- resume OPS.LOAD_ALL_TASK

-- ------------------------------------------------------------------ database + schemas
CREATE DATABASE IF NOT EXISTS GRIDWATCH COMMENT = 'GridWatch warehouse (ADSP 31011 final project)';
GRANT OWNERSHIP ON DATABASE GRIDWATCH TO ROLE GRIDWATCH_LOADER COPY CURRENT GRANTS;

-- The admin running this script activates the loader role to create the schemas, so the loader
-- owns them (no ownership transfers later). The role is granted to the current user by name.
EXECUTE IMMEDIATE $$
DECLARE
  u VARCHAR;
BEGIN
  SELECT CURRENT_USER() INTO :u;
  EXECUTE IMMEDIATE 'GRANT ROLE GRIDWATCH_LOADER TO USER "' || REPLACE(u, '"', '""') || '"';
  RETURN 'granted GRIDWATCH_LOADER to ' || u;
END;
$$;

USE ROLE GRIDWATCH_LOADER;
CREATE SCHEMA IF NOT EXISTS GRIDWATCH.STAGE COMMENT = 'Landed Gold exports and reference CSVs (COPY targets)';
CREATE SCHEMA IF NOT EXISTS GRIDWATCH.DW COMMENT = 'Star schema: conformed dims + facts';
CREATE SCHEMA IF NOT EXISTS GRIDWATCH.OPS COMMENT = 'Load procedures, load log, manifests, reconciliation';

USE ROLE ACCOUNTADMIN;
GRANT USAGE ON DATABASE GRIDWATCH TO ROLE GRIDWATCH_RO;
GRANT USAGE ON SCHEMA GRIDWATCH.DW TO ROLE GRIDWATCH_RO;
GRANT USAGE ON SCHEMA GRIDWATCH.OPS TO ROLE GRIDWATCH_RO;
GRANT SELECT ON ALL TABLES IN SCHEMA GRIDWATCH.DW TO ROLE GRIDWATCH_RO;
GRANT SELECT ON ALL VIEWS IN SCHEMA GRIDWATCH.DW TO ROLE GRIDWATCH_RO;
GRANT SELECT ON ALL TABLES IN SCHEMA GRIDWATCH.OPS TO ROLE GRIDWATCH_RO;
GRANT SELECT ON ALL VIEWS IN SCHEMA GRIDWATCH.OPS TO ROLE GRIDWATCH_RO;
GRANT SELECT ON FUTURE TABLES IN SCHEMA GRIDWATCH.DW TO ROLE GRIDWATCH_RO;
GRANT SELECT ON FUTURE VIEWS IN SCHEMA GRIDWATCH.DW TO ROLE GRIDWATCH_RO;
GRANT SELECT ON FUTURE TABLES IN SCHEMA GRIDWATCH.OPS TO ROLE GRIDWATCH_RO;
GRANT SELECT ON FUTURE VIEWS IN SCHEMA GRIDWATCH.OPS TO ROLE GRIDWATCH_RO;

-- ------------------------------------------------------------------ service users (key-pair only)
-- TYPE = SERVICE: no password, no MFA, cannot log in to Snowsight. Keys are generated locally by
-- models/snowflake/keypair.py into ~/.snowflake/ (never the repo); only public keys appear here.
CREATE USER IF NOT EXISTS GRIDWATCH_LOADER_SVC
  TYPE = SERVICE
  DEFAULT_ROLE = GRIDWATCH_LOADER
  DEFAULT_WAREHOUSE = GRIDWATCH_WH
  DEFAULT_NAMESPACE = 'GRIDWATCH.OPS'
  COMMENT = 'GridWatch loader: deploy.py, loads, reconcile.py';
CREATE USER IF NOT EXISTS GRIDWATCH_RO_SVC
  TYPE = SERVICE
  DEFAULT_ROLE = GRIDWATCH_RO
  DEFAULT_WAREHOUSE = GRIDWATCH_WH
  DEFAULT_NAMESPACE = 'GRIDWATCH.DW'
  COMMENT = 'GridWatch read-only: Streamlit app and Snowflake MCP server';
ALTER USER GRIDWATCH_LOADER_SVC SET RSA_PUBLIC_KEY = '{{LOADER_PUBLIC_KEY}}';
ALTER USER GRIDWATCH_RO_SVC SET RSA_PUBLIC_KEY = '{{RO_PUBLIC_KEY}}';
ALTER USER GRIDWATCH_LOADER_SVC SET TIMEZONE = 'UTC';
ALTER USER GRIDWATCH_RO_SVC SET TIMEZONE = 'UTC';
GRANT ROLE GRIDWATCH_LOADER TO USER GRIDWATCH_LOADER_SVC;
GRANT ROLE GRIDWATCH_RO TO USER GRIDWATCH_RO_SVC;

-- ------------------------------------------------------------------ checks (screenshot for evidence)
SHOW WAREHOUSES LIKE 'GRIDWATCH_WH';            -- size X-Small, auto_suspend 60, resource_monitor GRIDWATCH_RM
SHOW GRANTS TO ROLE GRIDWATCH_RO;               -- only USAGE and SELECT
DESC USER GRIDWATCH_LOADER_SVC;                 -- RSA_PUBLIC_KEY_FP is set

-- Last: the values tools/snowflake_connection.ps1 asks for (not secrets; keep them out of git).
SELECT CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME() AS ACCOUNT_IDENTIFIER,
       CURRENT_REGION() AS REGION;
