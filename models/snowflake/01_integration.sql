-- GridWatch: GCS storage integration, file formats and external stages.
-- Run as GRIDWATCH_LOADER (it holds CREATE INTEGRATION from 00_bootstrap.sql). Re-runnable.
-- Template variable BUCKET = the landing bucket name (no gs:// prefix), from env GRIDWATCH_BUCKET.
--
-- Works whether the Snowflake account runs on GCP, AWS or Azure: a GCS integration from another
-- cloud is allowed (egress is billed by Google on the bucket side; our files are small).
--
-- After the first run:
--   1. DESC STORAGE INTEGRATION GRIDWATCH_GCS;  -> property STORAGE_GCP_SERVICE_ACCOUNT
--   2. powershell tools/gcp/07_snowflake_gcs_grant.ps1 -ServiceAccount <that address>
--      (bucket-level read-only grant; Snowflake can only read exports/ and reference/ because
--      STORAGE_ALLOWED_LOCATIONS below restricts it on the Snowflake side)
--   3. LIST @GRIDWATCH.STAGE.EXPORTS;  -> should list files, not "access denied"
USE ROLE GRIDWATCH_LOADER;
USE WAREHOUSE GRIDWATCH_WH;
USE DATABASE GRIDWATCH;

-- IF NOT EXISTS, never OR REPLACE: replacing an integration rotates its GCP service account and
-- breaks the bucket grant. Allowed locations are (re)set with ALTER, which keeps the account.
CREATE STORAGE INTEGRATION IF NOT EXISTS GRIDWATCH_GCS
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'GCS'
  ENABLED = TRUE
  STORAGE_ALLOWED_LOCATIONS = ('gcs://{{BUCKET}}/exports/', 'gcs://{{BUCKET}}/reference/')
  COMMENT = 'GridWatch: read Gold exports and Cloud SQL reference exports from the landing bucket';
ALTER STORAGE INTEGRATION GRIDWATCH_GCS SET
  STORAGE_ALLOWED_LOCATIONS = ('gcs://{{BUCKET}}/exports/', 'gcs://{{BUCKET}}/reference/');

DESC STORAGE INTEGRATION GRIDWATCH_GCS;  -- copy STORAGE_GCP_SERVICE_ACCOUNT for step 2 above

-- ------------------------------------------------------------------ file formats
-- Parquet written by Spark: USE_LOGICAL_TYPE so TIMESTAMP_MICROS / DATE logical types load as
-- timestamps and dates (Databricks also writes INT96, which Snowflake reads as UTC).
CREATE OR REPLACE FILE FORMAT GRIDWATCH.STAGE.FF_PARQUET
  TYPE = PARQUET
  USE_LOGICAL_TYPE = TRUE
  COMMENT = 'Gold exports (Spark parquet)';

-- Cloud SQL reference exports: CSV with a header row. PARSE_HEADER lets COPY match columns by
-- name, so a column added in Cloud SQL does not shift the others.
CREATE OR REPLACE FILE FORMAT GRIDWATCH.STAGE.FF_CSV_HEADER
  TYPE = CSV
  PARSE_HEADER = TRUE
  FIELD_DELIMITER = ','
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  EMPTY_FIELD_AS_NULL = TRUE
  NULL_IF = ('', '\\N')
  ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
  ENCODING = 'UTF8'
  COMMENT = 'Cloud SQL reference exports (header row, matched by column name)';

CREATE OR REPLACE FILE FORMAT GRIDWATCH.STAGE.FF_JSON
  TYPE = JSON
  STRIP_OUTER_ARRAY = TRUE
  COMMENT = 'Export manifests exports/_manifests/{gold_table}/{run_id}.json';

-- ------------------------------------------------------------------ external stages
-- CREATE ... IF NOT EXISTS + ALTER (not OR REPLACE) keeps the stage object stable.
CREATE STAGE IF NOT EXISTS GRIDWATCH.STAGE.EXPORTS
  URL = 'gcs://{{BUCKET}}/exports/'
  STORAGE_INTEGRATION = GRIDWATCH_GCS
  FILE_FORMAT = (FORMAT_NAME = 'GRIDWATCH.STAGE.FF_PARQUET')
  COMMENT = 'exports/{gold_table}/{run_id}/part-*.parquet and exports/_manifests/';
ALTER STAGE GRIDWATCH.STAGE.EXPORTS SET
  URL = 'gcs://{{BUCKET}}/exports/'
  STORAGE_INTEGRATION = GRIDWATCH_GCS
  FILE_FORMAT = (FORMAT_NAME = 'GRIDWATCH.STAGE.FF_PARQUET');

CREATE STAGE IF NOT EXISTS GRIDWATCH.STAGE.REFERENCE
  URL = 'gcs://{{BUCKET}}/reference/'
  STORAGE_INTEGRATION = GRIDWATCH_GCS
  FILE_FORMAT = (FORMAT_NAME = 'GRIDWATCH.STAGE.FF_CSV_HEADER')
  COMMENT = 'reference/{table}/{YYYYMMDD}_{sha16}.csv (Cloud SQL exports with SCD2 columns)';
ALTER STAGE GRIDWATCH.STAGE.REFERENCE SET
  URL = 'gcs://{{BUCKET}}/reference/'
  STORAGE_INTEGRATION = GRIDWATCH_GCS
  FILE_FORMAT = (FORMAT_NAME = 'GRIDWATCH.STAGE.FF_CSV_HEADER');
