-- GridWatch "prove the numbers": source (Databricks export manifests, Cloud SQL reference
-- exports) vs warehouse (STAGE, DW). Re-runnable (CREATE OR REPLACE).
--
--   CALL GRIDWATCH.OPS.RECONCILE('<run_id>');          -- one export run + global integrity
--   CALL GRIDWATCH.OPS.RECONCILE('<run_id>', FALSE);   -- the run only
--   SELECT * FROM GRIDWATCH.OPS.V_RECONCILIATION_LATEST WHERE NOT PASSED;
-- tools/reconcile.py runs it for the latest run of every table and saves docs/evidence/.
--
-- Checks per Gold table in the run (manifest = {table, run_id, rows, min_key, max_key, sums}):
--   rows             manifest.rows      = distinct natural keys staged for the run
--   min_key/max_key  manifest          = MIN/MAX(event column) staged for the run
--   sum(<col>)       manifest.sums     = SUM(col) staged for the run (deduped per key)
--   keys_in_dw       every staged key of the run exists in DW
--   winner_rows      rows where this run holds the winning version = the matching DW rows
--   winner_sum(...)  same rows: SUM(col) in STAGE = SUM(col) in DW (the MERGE copied values)
--   unmerged_rows    0 rows of the run still waiting in STAGE
--   dw_range_rows / dw_range_sum(main)   DW rows and SUM(main measure) whose event column lies
--                    in [min_key, max_key] = manifest rows / sums. Exact when the run exports the
--                    full key range (snapshot); an incremental run makes it differ by design.
--                    A key a later run revised counts at this run's staged value, and
--   dw_range_revised_later  shows how many keys that is and that each DW version is newer.
-- Global checks (OPS.V_INTEGRITY_CHECKS): duplicate natural keys, unknown SKs, EIA regional totals
-- in FACT_BA_HOUR (double counting), DATE_KEY / HOUR_KEY vs Gold local time, orphan DATE_KEYs,
-- SCD2 overlaps and multiple current versions, reference rows vs dims, bridge weights sum to 1.
USE ROLE GRIDWATCH_LOADER;
USE WAREHOUSE GRIDWATCH_WH;
USE DATABASE GRIDWATCH;

-- ------------------------------------------------------------------ integrity checks (live view)
-- Each row: SOURCE_VALUE is what it must be, WAREHOUSE_VALUE what DW has. Zero-checks use 0.
CREATE OR REPLACE VIEW GRIDWATCH.OPS.V_INTEGRITY_CHECKS
COMMENT = 'Warehouse integrity checks; PASS when SOURCE_VALUE = WAREHOUSE_VALUE'
AS
WITH ref_ba AS (
  SELECT * FROM GRIDWATCH.STAGE.REF_BALANCING_AUTHORITY
  WHERE BA_CODE IS NOT NULL AND FILE_NAME = (SELECT FILE_NAME FROM GRIDWATCH.STAGE.REF_BALANCING_AUTHORITY
    ORDER BY LEFT(SPLIT_PART(FILE_NAME, '/', -1), 8) DESC, FILE_MODIFIED DESC NULLS LAST, FILE_NAME DESC LIMIT 1)
),
ref_zone AS (
  SELECT * FROM GRIDWATCH.STAGE.REF_NYISO_ZONE
  WHERE TRY_TO_NUMBER(PTID) IS NOT NULL AND FILE_NAME = (SELECT FILE_NAME FROM GRIDWATCH.STAGE.REF_NYISO_ZONE
    ORDER BY LEFT(SPLIT_PART(FILE_NAME, '/', -1), 8) DESC, FILE_MODIFIED DESC NULLS LAST, FILE_NAME DESC LIMIT 1)
),
ref_node AS (
  SELECT * FROM GRIDWATCH.STAGE.REF_PRICE_NODE
  WHERE TRY_TO_NUMBER(PTID) IS NOT NULL AND FILE_NAME = (SELECT FILE_NAME FROM GRIDWATCH.STAGE.REF_PRICE_NODE
    ORDER BY LEFT(SPLIT_PART(FILE_NAME, '/', -1), 8) DESC, FILE_MODIFIED DESC NULLS LAST, FILE_NAME DESC LIMIT 1)
),
ref_point AS (
  SELECT * FROM GRIDWATCH.STAGE.REF_WEATHER_POINT
  WHERE POINT_ID IS NOT NULL AND FILE_NAME = (SELECT FILE_NAME FROM GRIDWATCH.STAGE.REF_WEATHER_POINT
    ORDER BY LEFT(SPLIT_PART(FILE_NAME, '/', -1), 8) DESC, FILE_MODIFIED DESC NULLS LAST, FILE_NAME DESC LIMIT 1)
),
ref_weight AS (
  SELECT * FROM GRIDWATCH.STAGE.REF_BA_WEATHER_WEIGHT
  WHERE BA_CODE IS NOT NULL AND POINT_ID IS NOT NULL AND FILE_NAME = (SELECT FILE_NAME FROM GRIDWATCH.STAGE.REF_BA_WEATHER_WEIGHT
    ORDER BY LEFT(SPLIT_PART(FILE_NAME, '/', -1), 8) DESC, FILE_MODIFIED DESC NULLS LAST, FILE_NAME DESC LIMIT 1)
)
-- duplicates on the natural key (Snowflake does not enforce primary keys)
SELECT 'FACT_BA_HOUR.duplicate_keys' AS CHECK_NAME, 'ba_hour' AS TABLE_NAME, 0 AS SOURCE_VALUE,
       COUNT(*) - COUNT(DISTINCT BA_CODE, HOUR_START_UTC) AS WAREHOUSE_VALUE,
       'rows minus distinct (BA_CODE, HOUR_START_UTC)' AS DETAIL
FROM GRIDWATCH.DW.FACT_BA_HOUR
UNION ALL SELECT 'FACT_NYISO_ZONE_HOUR.duplicate_keys', 'nyiso_zone_hour', 0,
       COUNT(*) - COUNT(DISTINCT ZONE, HOUR_START_UTC), 'rows minus distinct (ZONE, HOUR_START_UTC)'
FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR
UNION ALL SELECT 'FACT_NODE_PRICE_HOUR.duplicate_keys', 'node_price_hour', 0,
       COUNT(*) - COUNT(DISTINCT PTID, HOUR_START_UTC), 'rows minus distinct (PTID, HOUR_START_UTC)'
FROM GRIDWATCH.DW.FACT_NODE_PRICE_HOUR
UNION ALL SELECT 'BA_ERROR_NORM.duplicate_keys', 'ba_error_norm', 0,
       COUNT(*) - COUNT(DISTINCT HASH(BA_CODE, MONTH, LOCAL_HOUR, REGIME_KEY)),
       'rows minus distinct (BA_CODE, MONTH, LOCAL_HOUR, REGIME_KEY)'
FROM GRIDWATCH.DW.BA_ERROR_NORM
UNION ALL SELECT 'BA_QUALITY.duplicate_keys', 'ba_quality', 0,
       COUNT(*) - COUNT(DISTINCT BA_CODE), 'rows minus distinct BA_CODE'
FROM GRIDWATCH.DW.BA_QUALITY
UNION ALL SELECT 'FACT_LIVE_ALERT.duplicate_keys', 'live_alerts', 0,
       COUNT(*) - COUNT(DISTINCT ENTITY_TYPE, ENTITY, HOUR_START_UTC),
       'rows minus distinct (ENTITY_TYPE, ENTITY, HOUR_START_UTC)'
FROM GRIDWATCH.DW.FACT_LIVE_ALERT
UNION ALL SELECT 'FACT_STREAM_BATCH.duplicate_keys', 'stream_batches', 0,
       COUNT(*) - COUNT(DISTINCT STREAM, BATCH_ID), 'rows minus distinct (STREAM, BATCH_ID)'
FROM GRIDWATCH.DW.FACT_STREAM_BATCH
-- unknown members: a fact whose dim row is missing from the reference data
UNION ALL SELECT 'FACT_BA_HOUR.unknown_ba', 'ba_hour', 0, COALESCE(COUNT_IF(BA_SK = -1), 0),
       'facts with BA_SK = -1 (BA_CODE missing from ref.balancing_authority)'
FROM GRIDWATCH.DW.FACT_BA_HOUR
UNION ALL SELECT 'FACT_NYISO_ZONE_HOUR.unknown_zone', 'nyiso_zone_hour', 0, COALESCE(COUNT_IF(ZONE_SK = -1), 0),
       'facts with ZONE_SK = -1 (PTID / zone missing from ref.nyiso_zone); the NYISO system total is not a zone'
FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR WHERE ZONE <> 'NYISO'
UNION ALL SELECT 'FACT_NODE_PRICE_HOUR.unknown_node', 'node_price_hour', 0, COALESCE(COUNT_IF(NODE_SK = -1), 0),
       'facts with NODE_SK = -1 (PTID missing from ref.price_node)'
FROM GRIDWATCH.DW.FACT_NODE_PRICE_HOUR
-- no double counting: EIA regional totals sum BAs already in the fact
UNION ALL SELECT 'FACT_BA_HOUR.regional_totals', 'ba_hour', 0, COUNT(*),
       'facts for EIA regions (ingest.eia.REGIONS or DIM_BA.IS_REGION); must be 0'
FROM GRIDWATCH.DW.FACT_BA_HOUR f
LEFT JOIN GRIDWATCH.DW.DIM_BA b ON b.BA_SK = f.BA_SK
WHERE COALESCE(b.IS_REGION, FALSE)
   OR f.BA_CODE IN ('US48', 'CAL', 'CAR', 'CENT', 'FLA', 'MIDA', 'MIDW', 'NE', 'NW', 'NY', 'SE',
                    'SW', 'TEN', 'TEX')
-- local time computed in Snowflake (CONVERT_TIMEZONE with DIM_BA.TIME_ZONE) = Gold local time
UNION ALL SELECT 'FACT_BA_HOUR.local_time_mismatch', 'ba_hour', 0,
       COALESCE(COUNT_IF(DATE_KEY <> TO_NUMBER(TO_CHAR(LOCAL_DATE, 'YYYYMMDD')) OR HOUR_KEY <> LOCAL_HOUR), 0),
       'DATE_KEY / HOUR_KEY differ from Gold LOCAL_DATE / LOCAL_HOUR (time zone or DST bug)'
FROM GRIDWATCH.DW.FACT_BA_HOUR WHERE LOCAL_DATE IS NOT NULL AND LOCAL_HOUR IS NOT NULL
UNION ALL SELECT 'FACT_NYISO_ZONE_HOUR.local_time_mismatch', 'nyiso_zone_hour', 0,
       COALESCE(COUNT_IF(DATE_KEY <> TO_NUMBER(TO_CHAR(LOCAL_DATE, 'YYYYMMDD')) OR HOUR_KEY <> LOCAL_HOUR), 0),
       'DATE_KEY / HOUR_KEY (America/New_York) differ from Gold LOCAL_DATE / LOCAL_HOUR'
FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR WHERE LOCAL_DATE IS NOT NULL AND LOCAL_HOUR IS NOT NULL
UNION ALL SELECT 'facts.orphan_date_key', '*', 0, COUNT(*),
       'fact DATE_KEYs not in DIM_DATE (2005-2027)'
FROM (
  SELECT DATE_KEY FROM GRIDWATCH.DW.FACT_BA_HOUR
  UNION ALL SELECT DATE_KEY FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR
  UNION ALL SELECT DATE_KEY FROM GRIDWATCH.DW.FACT_NODE_PRICE_HOUR
) f
WHERE NOT EXISTS (SELECT 1 FROM GRIDWATCH.DW.DIM_DATE d WHERE d.DATE_KEY = f.DATE_KEY)
-- SCD2 integrity: versions of one natural key never overlap; at most one is current
UNION ALL SELECT 'DIM_BA.scd2_overlaps', 'balancing_authority', 0, COALESCE(COUNT_IF(NXT < VALID_TO), 0),
       'versions whose VALID_TO is after the next VALID_FROM'
FROM (SELECT VALID_TO, LEAD(VALID_FROM) OVER (PARTITION BY BA_CODE ORDER BY VALID_FROM) AS NXT
      FROM GRIDWATCH.DW.DIM_BA WHERE BA_SK > 0)
UNION ALL SELECT 'DIM_NYISO_ZONE.scd2_overlaps', 'nyiso_zone', 0, COALESCE(COUNT_IF(NXT < VALID_TO), 0),
       'versions whose VALID_TO is after the next VALID_FROM'
FROM (SELECT VALID_TO, LEAD(VALID_FROM) OVER (PARTITION BY PTID ORDER BY VALID_FROM) AS NXT
      FROM GRIDWATCH.DW.DIM_NYISO_ZONE WHERE ZONE_SK > 0)
UNION ALL SELECT 'DIM_PRICE_NODE.scd2_overlaps', 'price_node', 0, COALESCE(COUNT_IF(NXT < VALID_TO), 0),
       'versions whose VALID_TO is after the next VALID_FROM'
FROM (SELECT VALID_TO, LEAD(VALID_FROM) OVER (PARTITION BY PTID ORDER BY VALID_FROM) AS NXT
      FROM GRIDWATCH.DW.DIM_PRICE_NODE WHERE NODE_SK > 0)
UNION ALL SELECT 'BRIDGE_BA_WEATHER.scd2_overlaps', 'ba_weather_weight', 0, COALESCE(COUNT_IF(NXT < VALID_TO), 0),
       'versions whose VALID_TO is after the next VALID_FROM'
FROM (SELECT VALID_TO, LEAD(VALID_FROM) OVER (PARTITION BY BA_CODE, POINT_ID ORDER BY VALID_FROM) AS NXT
      FROM GRIDWATCH.DW.BRIDGE_BA_WEATHER)
UNION ALL SELECT 'DIM_BA.multiple_current', 'balancing_authority', 0, COUNT(*),
       'BA_CODEs with more than one IS_CURRENT version'
FROM (SELECT BA_CODE FROM GRIDWATCH.DW.DIM_BA WHERE IS_CURRENT AND BA_SK > 0
      GROUP BY BA_CODE HAVING COUNT(*) > 1)
UNION ALL SELECT 'DIM_PRICE_NODE.multiple_current', 'price_node', 0, COUNT(*),
       'PTIDs with more than one IS_CURRENT version'
FROM (SELECT PTID FROM GRIDWATCH.DW.DIM_PRICE_NODE WHERE IS_CURRENT AND NODE_SK > 0
      GROUP BY PTID HAVING COUNT(*) > 1)
UNION ALL SELECT 'BRIDGE_BA_WEATHER.weights_sum_to_1', 'ba_weather_weight', 0, COUNT(*),
       'BAs whose current weights do not sum to 1 (+-1e-6)'
FROM (SELECT BA_CODE FROM GRIDWATCH.DW.BRIDGE_BA_WEATHER WHERE IS_CURRENT
      GROUP BY BA_CODE HAVING ABS(SUM(WEIGHT) - 1) > 1e-6)
-- Cloud SQL reference export (latest file) vs dims: same number of SCD2 versions
UNION ALL SELECT 'DIM_BA.rows_vs_reference', 'balancing_authority',
       (SELECT COUNT(DISTINCT TRIM(BA_CODE), COALESCE(GRIDWATCH.OPS.UTC_NTZ(VALID_FROM), '1900-01-01'::TIMESTAMP_NTZ)) FROM ref_ba),
       (SELECT COUNT(*) FROM GRIDWATCH.DW.DIM_BA WHERE BA_SK > 0),
       'versions in the latest reference/balancing_authority CSV vs DIM_BA'
UNION ALL SELECT 'DIM_NYISO_ZONE.rows_vs_reference', 'nyiso_zone',
       (SELECT COUNT(DISTINCT TRY_TO_NUMBER(PTID), COALESCE(GRIDWATCH.OPS.UTC_NTZ(VALID_FROM), '1900-01-01'::TIMESTAMP_NTZ)) FROM ref_zone),
       (SELECT COUNT(*) FROM GRIDWATCH.DW.DIM_NYISO_ZONE WHERE ZONE_SK > 0),
       'versions in the latest reference/nyiso_zone CSV vs DIM_NYISO_ZONE'
UNION ALL SELECT 'DIM_PRICE_NODE.rows_vs_reference', 'price_node',
       (SELECT COUNT(DISTINCT TRY_TO_NUMBER(PTID), COALESCE(GRIDWATCH.OPS.UTC_NTZ(VALID_FROM), '1900-01-01'::TIMESTAMP_NTZ)) FROM ref_node),
       (SELECT COUNT(*) FROM GRIDWATCH.DW.DIM_PRICE_NODE WHERE NODE_SK > 0),
       'versions in the latest reference/price_node CSV vs DIM_PRICE_NODE'
UNION ALL SELECT 'DIM_WEATHER_POINT.rows_vs_reference', 'weather_point',
       (SELECT COUNT(DISTINCT TRIM(POINT_ID)) FROM ref_point),
       (SELECT COUNT(*) FROM GRIDWATCH.DW.DIM_WEATHER_POINT WHERE POINT_SK > 0),
       'points in the latest reference/weather_point CSV vs DIM_WEATHER_POINT'
UNION ALL SELECT 'BRIDGE_BA_WEATHER.rows_vs_reference', 'ba_weather_weight',
       (SELECT COUNT(DISTINCT TRIM(BA_CODE), TRIM(POINT_ID), COALESCE(GRIDWATCH.OPS.UTC_NTZ(VALID_FROM), '1900-01-01'::TIMESTAMP_NTZ)) FROM ref_weight),
       (SELECT COUNT(*) FROM GRIDWATCH.DW.BRIDGE_BA_WEATHER),
       'versions in the latest reference/ba_weather_weight CSV vs BRIDGE_BA_WEATHER'
UNION ALL SELECT 'BRIDGE_BA_WEATHER.weight_total_vs_reference', 'ba_weather_weight',
       (SELECT ROUND(SUM(TRY_TO_DOUBLE(WEIGHT)), 6) FROM ref_weight),
       (SELECT ROUND(SUM(WEIGHT), 6) FROM GRIDWATCH.DW.BRIDGE_BA_WEATHER),
       'SUM(weight) in the latest reference CSV vs the bridge';

-- ------------------------------------------------------------------ one check -> one row
-- P_SOURCE_SQL / P_WAREHOUSE_SQL are scalar SQL expressions. P_KIND: 'num' (relative tolerance
-- 1e-9, absolute 1e-6: Spark and Snowflake add doubles in different orders) or 'ts' (exact).
CREATE OR REPLACE PROCEDURE GRIDWATCH.OPS.ADD_CHECK(
  P_CHECK_ID VARCHAR, P_RUN_ID VARCHAR, P_TABLE VARCHAR, P_CHECK VARCHAR,
  P_SOURCE_SQL VARCHAR, P_WAREHOUSE_SQL VARCHAR, P_KIND VARCHAR, P_DETAIL VARCHAR)
RETURNS BOOLEAN
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
DECLARE
  v_diff VARCHAR;
  v_pass VARCHAR;
  v_sql VARCHAR;
BEGIN
  IF (P_KIND = 'ts') THEN
    -- millisecond precision: TO_VARCHAR of a TIMESTAMP uses the session output format (FF3),
    -- while manifests carry Spark's microseconds
    v_diff := 'DATEDIFF(second, GRIDWATCH.OPS.UTC_NTZ(TO_VARCHAR(s)), GRIDWATCH.OPS.UTC_NTZ(TO_VARCHAR(w)))';
    v_pass := 'EQUAL_NULL(DATE_TRUNC(millisecond, GRIDWATCH.OPS.UTC_NTZ(TO_VARCHAR(s))),'
           || ' DATE_TRUNC(millisecond, GRIDWATCH.OPS.UTC_NTZ(TO_VARCHAR(w))))';
  ELSE
    v_diff := 'TO_DOUBLE(w) - TO_DOUBLE(s)';
    v_pass := 'IFF(TO_DOUBLE(s) IS NULL AND TO_DOUBLE(w) IS NULL, TRUE, COALESCE(ABS(TO_DOUBLE(w) - TO_DOUBLE(s)) <= GREATEST(1e-6, 1e-9 * ABS(TO_DOUBLE(s))), FALSE))';
  END IF;
  v_sql := 'INSERT INTO GRIDWATCH.OPS.RECONCILIATION (CHECK_ID, RUN_ID, TABLE_NAME, CHECK_NAME,'
        || ' SOURCE_VALUE, WAREHOUSE_VALUE, DIFF, PASSED, CHECKED_AT, DETAIL)'
        || ' SELECT ?, ?, ?, ?, TO_VARCHAR(s), TO_VARCHAR(w), ' || v_diff || ', ' || v_pass
        || ', SYSDATE(), ? FROM (SELECT (' || P_SOURCE_SQL || ') AS s, (' || P_WAREHOUSE_SQL || ') AS w)';
  EXECUTE IMMEDIATE :v_sql USING (P_CHECK_ID, P_RUN_ID, P_TABLE, P_CHECK, P_DETAIL);
  RETURN TRUE;
END;
$$;

-- ------------------------------------------------------------------ reconcile one export run
CREATE OR REPLACE PROCEDURE GRIDWATCH.OPS.RECONCILE(P_RUN_ID VARCHAR, P_INCLUDE_GLOBAL BOOLEAN DEFAULT TRUE)
RETURNS VARIANT
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
DECLARE
  v_check_id VARCHAR DEFAULT UUID_STRING();
  v_run VARCHAR;
  v_table VARCHAR;
  v_stage VARCHAR;
  v_dw VARCHAR;
  v_keys VARCHAR;
  v_event VARCHAR;
  v_version VARCHAR;
  v_main VARCHAR;
  v_nullable BOOLEAN;
  v_on VARCHAR;
  v_skeys VARCHAR;
  v_man VARCHAR;
  v_run_rows VARCHAR;
  v_run_keys VARCHAR;
  v_win VARCHAR;
  v_min VARCHAR;
  v_max VARCHAR;
  v_col VARCHAR;
  v_key_raw VARCHAR;
  v_type VARCHAR;
  v_agg_x VARCHAR;
  v_agg_d VARCHAR;
  v_src VARCHAR;
  v_wh VARCHAR;
  v_range VARCHAR;
  v_n NUMBER DEFAULT 0;
  v_failed NUMBER DEFAULT 0;
BEGIN
  v_run := '''' || REPLACE(P_RUN_ID, '''', '''''') || '''';

  -- ---------------------------------------------------------------- per table: rows, keys, values
  LET rs_tables RESULTSET := (
    SELECT g.GOLD_TABLE, g.STAGE_TABLE, g.DW_TABLE, g.KEY_COLS, g.EVENT_COL, g.VERSION_COL,
           g.MAIN_MEASURE, g.NULLABLE_KEYS
    FROM GRIDWATCH.OPS.EXPORT_MANIFEST m
    JOIN GRIDWATCH.OPS.GOLD_TABLE_MAP g ON g.GOLD_TABLE = m.TABLE_NAME
    WHERE m.RUN_ID = :P_RUN_ID
    ORDER BY g.LOAD_ORDER);
  LET c_tables CURSOR FOR rs_tables;
  FOR rec IN c_tables DO
    v_table := rec.GOLD_TABLE;
    v_stage := 'GRIDWATCH.STAGE.' || rec.STAGE_TABLE;
    v_dw := 'GRIDWATCH.DW.' || rec.DW_TABLE;
    v_keys := rec.KEY_COLS;
    v_event := rec.EVENT_COL;
    v_version := rec.VERSION_COL;
    v_main := rec.MAIN_MEASURE;
    v_nullable := rec.NULLABLE_KEYS;
    SELECT LISTAGG(IFF(:v_nullable, 'EQUAL_NULL(s.' || TRIM(VALUE) || ', d.' || TRIM(VALUE) || ')',
                       's.' || TRIM(VALUE) || ' = d.' || TRIM(VALUE)), ' AND ') WITHIN GROUP (ORDER BY INDEX),
           LISTAGG('s.' || TRIM(VALUE), ', ') WITHIN GROUP (ORDER BY INDEX)
      INTO :v_on, :v_skeys
    FROM TABLE(SPLIT_TO_TABLE(:v_keys, ','));

    v_man := ' FROM GRIDWATCH.OPS.EXPORT_MANIFEST m WHERE m.TABLE_NAME = ''' || v_table
          || ''' AND m.RUN_ID = ' || v_run;
    -- the run's staged rows, one per file row (a file copied twice counts once) ...
    v_run_rows := '(SELECT * FROM ' || v_stage || ' WHERE RUN_ID = ' || v_run
               || ' QUALIFY ROW_NUMBER() OVER (PARTITION BY FILE_NAME, FILE_ROW ORDER BY LOADED_AT) = 1)';
    -- ... and one per natural key (at-least-once exports may repeat a key inside a run)
    v_run_keys := '(SELECT * FROM ' || v_run_rows || ' QUALIFY ROW_NUMBER() OVER (PARTITION BY '
               || v_keys || ' ORDER BY ' || v_version || ' DESC NULLS LAST, FILE_NAME DESC, FILE_ROW DESC) = 1)';
    -- keys whose winning merged version (same order as the MERGE) comes from this run
    v_win := '(SELECT * FROM (SELECT * FROM ' || v_stage || ' WHERE MERGED_AT IS NOT NULL'
          || ' QUALIFY ROW_NUMBER() OVER (PARTITION BY ' || v_keys || ' ORDER BY ' || v_version
          || ' DESC NULLS LAST, RUN_ID DESC, FILE_NAME DESC, FILE_ROW DESC) = 1) WHERE RUN_ID = ' || v_run || ')';
    v_min := 'IFF(IS_OBJECT(m.MIN_KEY), GET(m.MIN_KEY, ''' || LOWER(v_event) || '''), IFF(IS_ARRAY(m.MIN_KEY),'
          || ' GET(m.MIN_KEY, ARRAY_SIZE(m.MIN_KEY) - 1), m.MIN_KEY))';
    v_max := 'IFF(IS_OBJECT(m.MAX_KEY), GET(m.MAX_KEY, ''' || LOWER(v_event) || '''), IFF(IS_ARRAY(m.MAX_KEY),'
          || ' GET(m.MAX_KEY, ARRAY_SIZE(m.MAX_KEY) - 1), m.MAX_KEY))';

    v_src := '(SELECT m.ROW_COUNT' || v_man || ')';
    v_wh := '(SELECT COUNT(*) FROM ' || v_run_keys || ')';
    CALL GRIDWATCH.OPS.ADD_CHECK(:v_check_id, :P_RUN_ID, :v_table, :v_table || '.rows', :v_src, :v_wh,
                                 'num', 'manifest rows vs distinct natural keys staged for the run');

    v_src := '(SELECT ' || v_min || v_man || ')';
    v_wh := '(SELECT MIN(' || v_event || ') FROM ' || v_run_keys || ')';
    CALL GRIDWATCH.OPS.ADD_CHECK(:v_check_id, :P_RUN_ID, :v_table, :v_table || '.min_key', :v_src, :v_wh,
                                 'ts', 'manifest min_key vs MIN(' || :v_event || ') staged');
    v_src := '(SELECT ' || v_max || v_man || ')';
    v_wh := '(SELECT MAX(' || v_event || ') FROM ' || v_run_keys || ')';
    CALL GRIDWATCH.OPS.ADD_CHECK(:v_check_id, :P_RUN_ID, :v_table, :v_table || '.max_key', :v_src, :v_wh,
                                 'ts', 'manifest max_key vs MAX(' || :v_event || ') staged');

    v_src := '(SELECT COUNT(*) FROM ' || v_run_keys || ')';
    v_wh := '(SELECT COUNT(DISTINCT HASH(' || v_skeys || ')) FROM ' || v_run_keys || ' s JOIN '
         || v_dw || ' d ON ' || v_on || ')';
    CALL GRIDWATCH.OPS.ADD_CHECK(:v_check_id, :P_RUN_ID, :v_table, :v_table || '.keys_in_dw', :v_src, :v_wh,
                                 'num', 'staged keys of the run found in ' || :v_dw);

    v_src := '(SELECT COUNT(*) FROM ' || v_win || ')';
    v_wh := '(SELECT COUNT(*) FROM ' || v_win || ' s JOIN ' || v_dw || ' d ON ' || v_on || ')';
    CALL GRIDWATCH.OPS.ADD_CHECK(:v_check_id, :P_RUN_ID, :v_table, :v_table || '.winner_rows', :v_src, :v_wh,
                                 'num', 'keys whose current version is from this run vs matching DW rows (dupes show here)');

    v_src := '(SELECT SUM(s.' || v_main || ') FROM ' || v_win || ' s)';
    v_wh := '(SELECT SUM(d.' || v_main || ') FROM ' || v_win || ' s JOIN ' || v_dw || ' d ON ' || v_on || ')';
    CALL GRIDWATCH.OPS.ADD_CHECK(:v_check_id, :P_RUN_ID, :v_table, :v_table || '.winner_sum(' || :v_main || ')',
                                 :v_src, :v_wh, 'num', 'same rows: SUM in STAGE vs SUM in DW');

    v_src := '0';
    v_wh := '(SELECT COUNT(*) FROM ' || v_stage || ' WHERE RUN_ID = ' || v_run || ' AND MERGED_AT IS NULL)';
    CALL GRIDWATCH.OPS.ADD_CHECK(:v_check_id, :P_RUN_ID, :v_table, :v_table || '.unmerged_rows', :v_src, :v_wh,
                                 'num', 'rows of the run still waiting in STAGE (run incomplete or LOAD_GOLD not run)');

    v_src := '(SELECT m.ROW_COUNT' || v_man || ')';
    v_wh := '(SELECT COUNT(*) FROM ' || v_dw || ' d, (SELECT GRIDWATCH.OPS.UTC_NTZ(TO_VARCHAR(' || v_min
         || ')) AS LO, GRIDWATCH.OPS.UTC_NTZ(TO_VARCHAR(' || v_max || ')) AS HI' || v_man || ') r'
         || ' WHERE d.' || v_event || ' BETWEEN r.LO AND r.HI)';
    CALL GRIDWATCH.OPS.ADD_CHECK(:v_check_id, :P_RUN_ID, :v_table, :v_table || '.dw_range_rows', :v_src, :v_wh,
                                 'num', 'DW rows with ' || :v_event || ' in [min_key, max_key] vs manifest rows (exact for full-range exports)');

    -- DW rows in the run's key range; a key a later run revised is valued as this run staged it
    v_range := ' FROM ' || v_dw || ' d CROSS JOIN (SELECT GRIDWATCH.OPS.UTC_NTZ(TO_VARCHAR(' || v_min
            || ')) AS LO, GRIDWATCH.OPS.UTC_NTZ(TO_VARCHAR(' || v_max || ')) AS HI' || v_man || ') r'
            || ' LEFT JOIN ' || v_run_keys || ' s ON ' || v_on
            || ' WHERE d.' || v_event || ' BETWEEN r.LO AND r.HI';
    v_src := '(SELECT TO_DOUBLE(GET(m.SUMS, ''' || LOWER(v_main) || '''))' || v_man || ')';
    v_wh := '(SELECT SUM(IFF(d.RUN_ID = ' || v_run || ', d.' || v_main || ', s.' || v_main || '))' || v_range || ')';
    CALL GRIDWATCH.OPS.ADD_CHECK(:v_check_id, :P_RUN_ID, :v_table, :v_table || '.dw_range_sum(' || :v_main || ')',
                                 :v_src, :v_wh, 'num', 'DW SUM over the manifest key range vs manifest sums; keys a later run revised count at this run''s value (exact for full-range exports)');

    -- those revised keys: the MERGE invariant is that the DW version is never older than ours
    v_src := '(SELECT COUNT(s.' || v_version || ')' || v_range || ' AND d.RUN_ID <> ' || v_run || ')';
    v_wh := '(SELECT COALESCE(COUNT_IF(d.' || v_version || ' >= s.' || v_version || '), 0)' || v_range
         || ' AND d.RUN_ID <> ' || v_run || ')';
    CALL GRIDWATCH.OPS.ADD_CHECK(:v_check_id, :P_RUN_ID, :v_table, :v_table || '.dw_range_revised_later',
                                 :v_src, :v_wh, 'num', 'keys of the run now held by another run vs those whose DW version is newer or equal (latest version wins)');
  END FOR;

  -- ---------------------------------------------------------------- per manifest sum column
  LET rs_sums RESULTSET := (
    SELECT x.*, c.DATA_TYPE
    FROM (
      SELECT g.GOLD_TABLE, g.STAGE_TABLE, g.DW_TABLE, g.KEY_COLS, g.VERSION_COL, g.NULLABLE_KEYS,
             f.KEY AS KEY_RAW, UPPER(f.KEY) AS COL
      FROM GRIDWATCH.OPS.EXPORT_MANIFEST m,
           GRIDWATCH.OPS.GOLD_TABLE_MAP g,
           LATERAL FLATTEN(INPUT => m.SUMS) f
      WHERE g.GOLD_TABLE = m.TABLE_NAME AND m.RUN_ID = :P_RUN_ID AND IS_OBJECT(m.SUMS)
    ) x
    LEFT JOIN GRIDWATCH.INFORMATION_SCHEMA.COLUMNS c
      ON c.TABLE_SCHEMA = 'STAGE' AND c.TABLE_NAME = x.STAGE_TABLE AND c.COLUMN_NAME = x.COL
    ORDER BY x.GOLD_TABLE, x.COL);
  LET c_sums CURSOR FOR rs_sums;
  FOR rec IN c_sums DO
    v_table := rec.GOLD_TABLE;
    v_stage := 'GRIDWATCH.STAGE.' || rec.STAGE_TABLE;
    v_dw := 'GRIDWATCH.DW.' || rec.DW_TABLE;
    v_keys := rec.KEY_COLS;
    v_version := rec.VERSION_COL;
    v_nullable := rec.NULLABLE_KEYS;
    v_col := rec.COL;
    v_key_raw := REPLACE(rec.KEY_RAW, '''', '''''');
    v_type := rec.DATA_TYPE;
    v_man := ' FROM GRIDWATCH.OPS.EXPORT_MANIFEST m WHERE m.TABLE_NAME = ''' || v_table
          || ''' AND m.RUN_ID = ' || v_run;
    v_src := '(SELECT TO_DOUBLE(GET(m.SUMS, ''' || v_key_raw || '''))' || v_man || ')';
    IF (v_type IS NULL) THEN
      CALL GRIDWATCH.OPS.ADD_CHECK(:v_check_id, :P_RUN_ID, :v_table, :v_table || '.sum(' || :v_col || ')',
                                   :v_src, 'NULL', 'num', 'manifest sums a column that is not in the contract');
    ELSE
      SELECT LISTAGG(IFF(:v_nullable, 'EQUAL_NULL(s.' || TRIM(VALUE) || ', d.' || TRIM(VALUE) || ')',
                         's.' || TRIM(VALUE) || ' = d.' || TRIM(VALUE)), ' AND ') WITHIN GROUP (ORDER BY INDEX)
        INTO :v_on
      FROM TABLE(SPLIT_TO_TABLE(:v_keys, ','));
      v_run_keys := '(SELECT * FROM (SELECT * FROM ' || v_stage || ' WHERE RUN_ID = ' || v_run
                 || ' QUALIFY ROW_NUMBER() OVER (PARTITION BY FILE_NAME, FILE_ROW ORDER BY LOADED_AT) = 1)'
                 || ' QUALIFY ROW_NUMBER() OVER (PARTITION BY ' || v_keys || ' ORDER BY ' || v_version
                 || ' DESC NULLS LAST, FILE_NAME DESC, FILE_ROW DESC) = 1)';
      v_win := '(SELECT * FROM (SELECT * FROM ' || v_stage || ' WHERE MERGED_AT IS NOT NULL'
            || ' QUALIFY ROW_NUMBER() OVER (PARTITION BY ' || v_keys || ' ORDER BY ' || v_version
            || ' DESC NULLS LAST, RUN_ID DESC, FILE_NAME DESC, FILE_ROW DESC) = 1) WHERE RUN_ID = ' || v_run || ')';
      IF (v_type = 'BOOLEAN') THEN
        v_agg_x := 'COALESCE(COUNT_IF(x.' || v_col || '), 0)';
        v_agg_d := 'COALESCE(COUNT_IF(d.' || v_col || '), 0)';
      ELSE
        v_agg_x := 'SUM(x.' || v_col || ')';
        v_agg_d := 'SUM(d.' || v_col || ')';
      END IF;
      v_wh := '(SELECT ' || v_agg_x || ' FROM ' || v_run_keys || ' x)';
      CALL GRIDWATCH.OPS.ADD_CHECK(:v_check_id, :P_RUN_ID, :v_table, :v_table || '.sum(' || :v_col || ')',
                                   :v_src, :v_wh, 'num', 'manifest sum vs SUM over the run''s staged keys');
      v_src := '(SELECT ' || v_agg_x || ' FROM ' || v_win || ' x)';
      v_wh := '(SELECT ' || v_agg_d || ' FROM ' || v_win || ' s JOIN ' || v_dw || ' d ON ' || v_on || ')';
      CALL GRIDWATCH.OPS.ADD_CHECK(:v_check_id, :P_RUN_ID, :v_table, :v_table || '.winner_sum(' || :v_col || ')',
                                   :v_src, :v_wh, 'num', 'keys won by this run: SUM in STAGE vs SUM in DW');
    END IF;
  END FOR;

  -- ---------------------------------------------------------------- global integrity
  IF (P_INCLUDE_GLOBAL) THEN
    INSERT INTO GRIDWATCH.OPS.RECONCILIATION (CHECK_ID, RUN_ID, TABLE_NAME, CHECK_NAME, SOURCE_VALUE,
                                              WAREHOUSE_VALUE, DIFF, PASSED, CHECKED_AT, DETAIL)
    SELECT :v_check_id, :P_RUN_ID, TABLE_NAME, CHECK_NAME, TO_VARCHAR(SOURCE_VALUE),
           TO_VARCHAR(WAREHOUSE_VALUE), WAREHOUSE_VALUE - SOURCE_VALUE,
           EQUAL_NULL(SOURCE_VALUE, WAREHOUSE_VALUE), SYSDATE(), DETAIL
    FROM GRIDWATCH.OPS.V_INTEGRITY_CHECKS;
  END IF;

  SELECT COUNT(*), COALESCE(COUNT_IF(NOT PASSED), 0) INTO :v_n, :v_failed
  FROM GRIDWATCH.OPS.RECONCILIATION WHERE CHECK_ID = :v_check_id;
  RETURN OBJECT_CONSTRUCT('check_id', v_check_id, 'run_id', P_RUN_ID, 'checks', v_n,
                          'failed', v_failed);
END;
$$;
