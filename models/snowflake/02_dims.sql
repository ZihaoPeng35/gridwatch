-- GridWatch star: dimensions (GRIDWATCH.DW). Re-runnable: tables are CREATE IF NOT EXISTS and the
-- static dimensions (date, hour, temperature regime) are MERGEd from generated rows, so a re-run
-- inserts nothing new. SCD2 dims are filled by OPS.LOAD_REFERENCE() (04_load_procs.sql) from the
-- Cloud SQL reference exports, which already carry VALID_FROM / VALID_TO / IS_CURRENT.
--
-- Key rules (docs/interfaces.md, "Snowflake star"):
--   * Surrogate keys are NUMBER identities; natural keys are kept as columns.
--   * SCD2: VALID_FROM <= ts < VALID_TO, VALID_TO = 9999-12-31 while open, IS_CURRENT.
--   * SK = -1 is the "unknown" member, so a fact never loses a row when a dim row is missing.
--     Facts also keep the natural key, so the unknown member never merges two entities.
USE ROLE GRIDWATCH_LOADER;
USE WAREHOUSE GRIDWATCH_WH;
USE SCHEMA GRIDWATCH.DW;

-- ------------------------------------------------------------------ DIM_DATE (static)
CREATE TABLE IF NOT EXISTS GRIDWATCH.DW.DIM_DATE (
  DATE_KEY      NUMBER(8,0)  NOT NULL COMMENT 'YYYYMMDD, local date of the entity',
  DATE          DATE         NOT NULL,
  YEAR          NUMBER(4,0)  NOT NULL,
  MONTH         NUMBER(2,0)  NOT NULL,
  DAY           NUMBER(2,0)  NOT NULL,
  DOW           NUMBER(1,0)  NOT NULL COMMENT 'ISO day of week: 1 = Monday ... 7 = Sunday',
  IS_WEEKEND    BOOLEAN      NOT NULL,
  SEASON        VARCHAR(6)   NOT NULL COMMENT 'DJF winter, MAM spring, JJA summer, SON fall',
  IS_US_HOLIDAY BOOLEAN      NOT NULL COMMENT 'U.S. federal holiday on its observed date (OPM rule)',
  HOLIDAY_NAME  VARCHAR(40),
  PRIMARY KEY (DATE_KEY)
) COMMENT = 'Calendar 2005-01-01..2027-12-31';

-- Observed federal holidays: a fixed-date holiday on Saturday is observed on Friday, on Sunday
-- on Monday. Juneteenth only from 2021. (NERC's off-peak holiday list is a subset of these.)
MERGE INTO GRIDWATCH.DW.DIM_DATE t
USING (
  WITH d AS (
    SELECT DATEADD(day, ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1, '2005-01-01'::DATE) AS dt
    FROM TABLE(GENERATOR(ROWCOUNT => 8400))
  ),
  p AS (
    SELECT dt, YEAR(dt) AS y, MONTH(dt) AS m, DAY(dt) AS dd, DAYOFWEEKISO(dt) AS dow FROM d
  ),
  h AS (
    SELECT p.*,
      CASE
        WHEN (m = 1 AND dd = 1 AND dow <= 5) OR (m = 12 AND dd = 31 AND dow = 5)
          OR (m = 1 AND dd = 2 AND dow = 1) THEN 'New Year''s Day'
        WHEN m = 1 AND dow = 1 AND dd BETWEEN 15 AND 21 THEN 'Martin Luther King Jr. Day'
        WHEN m = 2 AND dow = 1 AND dd BETWEEN 15 AND 21 THEN 'Washington''s Birthday'
        WHEN m = 5 AND dow = 1 AND dd >= 25 THEN 'Memorial Day'
        WHEN y >= 2021 AND ((m = 6 AND dd = 19 AND dow <= 5) OR (m = 6 AND dd = 18 AND dow = 5)
          OR (m = 6 AND dd = 20 AND dow = 1)) THEN 'Juneteenth'
        WHEN (m = 7 AND dd = 4 AND dow <= 5) OR (m = 7 AND dd = 3 AND dow = 5)
          OR (m = 7 AND dd = 5 AND dow = 1) THEN 'Independence Day'
        WHEN m = 9 AND dow = 1 AND dd <= 7 THEN 'Labor Day'
        WHEN m = 10 AND dow = 1 AND dd BETWEEN 8 AND 14 THEN 'Columbus Day'
        WHEN (m = 11 AND dd = 11 AND dow <= 5) OR (m = 11 AND dd = 10 AND dow = 5)
          OR (m = 11 AND dd = 12 AND dow = 1) THEN 'Veterans Day'
        WHEN m = 11 AND dow = 4 AND dd BETWEEN 22 AND 28 THEN 'Thanksgiving Day'
        WHEN (m = 12 AND dd = 25 AND dow <= 5) OR (m = 12 AND dd = 24 AND dow = 5)
          OR (m = 12 AND dd = 26 AND dow = 1) THEN 'Christmas Day'
      END AS holiday_name
    FROM p
  )
  SELECT TO_NUMBER(TO_CHAR(dt, 'YYYYMMDD')) AS date_key, dt, y, m, dd, dow,
         dow >= 6 AS is_weekend,
         CASE WHEN m IN (12, 1, 2) THEN 'winter' WHEN m IN (3, 4, 5) THEN 'spring'
              WHEN m IN (6, 7, 8) THEN 'summer' ELSE 'fall' END AS season,
         holiday_name IS NOT NULL AS is_us_holiday, holiday_name
  FROM h
  WHERE dt <= '2027-12-31'::DATE
) s
ON t.DATE_KEY = s.date_key
WHEN MATCHED AND (NOT EQUAL_NULL(t.HOLIDAY_NAME, s.holiday_name) OR t.SEASON <> s.season) THEN
  UPDATE SET t.IS_US_HOLIDAY = s.is_us_holiday, t.HOLIDAY_NAME = s.holiday_name, t.SEASON = s.season
WHEN NOT MATCHED THEN
  INSERT (DATE_KEY, DATE, YEAR, MONTH, DAY, DOW, IS_WEEKEND, SEASON, IS_US_HOLIDAY, HOLIDAY_NAME)
  VALUES (s.date_key, s.dt, s.y, s.m, s.dd, s.dow, s.is_weekend, s.season, s.is_us_holiday,
          s.holiday_name);

-- ------------------------------------------------------------------ DIM_HOUR (static)
CREATE TABLE IF NOT EXISTS GRIDWATCH.DW.DIM_HOUR (
  HOUR_KEY     NUMBER(2,0) NOT NULL COMMENT 'Local hour beginning 0..23 (Gold local_hour)',
  HOUR_ENDING  NUMBER(2,0) NOT NULL COMMENT 'HE 1..24, the convention EIA and NERC use',
  IS_PEAK      BOOLEAN     NOT NULL COMMENT 'HE 8-23 (NERC on-peak hours); peak also needs a weekday that is not a NERC holiday, see DW.V_BA_HOUR.IS_ON_PEAK',
  DAYPART      VARCHAR(10) NOT NULL COMMENT 'night 0-5, morning 6-11, afternoon 12-17, evening 18-23',
  PRIMARY KEY (HOUR_KEY)
);
MERGE INTO GRIDWATCH.DW.DIM_HOUR t
USING (
  SELECT h AS hour_key, h + 1 AS hour_ending, (h + 1) BETWEEN 8 AND 23 AS is_peak,
         CASE WHEN h < 6 THEN 'night' WHEN h < 12 THEN 'morning'
              WHEN h < 18 THEN 'afternoon' ELSE 'evening' END AS daypart
  FROM (SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1 AS h FROM TABLE(GENERATOR(ROWCOUNT => 24)))
) s
ON t.HOUR_KEY = s.hour_key
WHEN MATCHED AND (t.IS_PEAK <> s.is_peak OR t.DAYPART <> s.daypart) THEN
  UPDATE SET t.IS_PEAK = s.is_peak, t.DAYPART = s.daypart, t.HOUR_ENDING = s.hour_ending
WHEN NOT MATCHED THEN INSERT (HOUR_KEY, HOUR_ENDING, IS_PEAK, DAYPART)
  VALUES (s.hour_key, s.hour_ending, s.is_peak, s.daypart);

-- ------------------------------------------------------------------ DIM_TEMP_REGIME (static)
-- Values mirror lake.contracts.TEMP_REGIMES (tests/test_snowflake_sql.py checks they match).
-- Bounds are [LOW_F, HIGH_F); NULL means open-ended.
CREATE TABLE IF NOT EXISTS GRIDWATCH.DW.DIM_TEMP_REGIME (
  REGIME_KEY NUMBER(1,0) NOT NULL,
  LABEL      VARCHAR(10) NOT NULL,
  LOW_F      FLOAT,
  HIGH_F     FLOAT,
  PRIMARY KEY (REGIME_KEY)
) COMMENT = 'Temperature bands used for "similar weather" norms';
MERGE INTO GRIDWATCH.DW.DIM_TEMP_REGIME t
USING (
  SELECT column1 AS regime_key, column2 AS label, column3::FLOAT AS low_f, column4::FLOAT AS high_f
  FROM VALUES
    (1, '<20F', NULL, 20.0),
    (2, '20-35F', 20.0, 35.0),
    (3, '35-50F', 35.0, 50.0),
    (4, '50-65F', 50.0, 65.0),
    (5, '65-80F', 65.0, 80.0),
    (6, '80-90F', 80.0, 90.0),
    (7, '>=90F', 90.0, NULL)
) s
ON t.REGIME_KEY = s.regime_key
WHEN MATCHED AND (t.LABEL <> s.label OR NOT EQUAL_NULL(t.LOW_F, s.low_f)
                  OR NOT EQUAL_NULL(t.HIGH_F, s.high_f)) THEN
  UPDATE SET t.LABEL = s.label, t.LOW_F = s.low_f, t.HIGH_F = s.high_f
WHEN NOT MATCHED THEN INSERT (REGIME_KEY, LABEL, LOW_F, HIGH_F)
  VALUES (s.regime_key, s.label, s.low_f, s.high_f);

-- ------------------------------------------------------------------ SCD2 dimensions
CREATE TABLE IF NOT EXISTS GRIDWATCH.DW.DIM_BA (
  BA_SK              NUMBER IDENTITY(1, 1) ORDER NOT NULL,
  BA_CODE            VARCHAR(10)   NOT NULL COMMENT 'EIA respondent code (natural key)',
  BA_NAME            VARCHAR(200),
  REGION_CODE        VARCHAR(10),
  TIME_ZONE          VARCHAR(40)   COMMENT 'IANA zone; local DATE_KEY / HOUR_KEY use it',
  PUBLISHES_FORECAST BOOLEAN,
  IS_REGION          BOOLEAN       COMMENT 'EIA regional total, never in FACT_BA_HOUR',
  VALID_FROM         TIMESTAMP_NTZ NOT NULL,
  VALID_TO           TIMESTAMP_NTZ NOT NULL DEFAULT '9999-12-31'::TIMESTAMP_NTZ,
  IS_CURRENT         BOOLEAN       NOT NULL,
  IS_LATEST          BOOLEAN       DEFAULT FALSE
                     COMMENT 'Latest version of the BA_CODE (max VALID_FROM); label facts with it',
  SOURCE_FILE        VARCHAR(300)  COMMENT 'reference/ CSV the version came from',
  LOADED_AT          TIMESTAMP_NTZ,
  UPDATED_AT         TIMESTAMP_NTZ,
  PRIMARY KEY (BA_SK),
  UNIQUE (BA_CODE, VALID_FROM)
) COMMENT = 'Balancing authorities, SCD2 from ref.balancing_authority';
-- IS_LATEST was added after the first deploy. IS_CURRENT marks the version valid today, so a
-- RETIRED BA (its only/last version closed, e.g. OVEC, WAUE) has no current row at all, and a join
-- on IS_CURRENT drops the labels of its history facts. IS_LATEST is TRUE on exactly one row per
-- BA_CODE: the current version for an active BA, the last closed version for a retired one. It is
-- recomputed by OPS.LOAD_REFERENCE() after every DIM_BA merge (and once below for existing rows).
-- IF NOT EXISTS keeps re-apply idempotent; on an existing account the column lands after
-- UPDATED_AT (queries select it by name).
ALTER TABLE GRIDWATCH.DW.DIM_BA ADD COLUMN IF NOT EXISTS IS_LATEST BOOLEAN DEFAULT FALSE
  COMMENT 'Latest version of the BA_CODE (max VALID_FROM); label facts with it';

CREATE TABLE IF NOT EXISTS GRIDWATCH.DW.DIM_NYISO_ZONE (
  ZONE_SK     NUMBER IDENTITY(1, 1) ORDER NOT NULL,
  PTID        NUMBER(10,0)  NOT NULL COMMENT 'NYISO point ID (natural key)',
  ZONE_NAME   VARCHAR(20)   COMMENT 'pal spelling, e.g. N.Y.C.',
  ISOLF_NAME  VARCHAR(20)   COMMENT 'isolf column spelling, e.g. N.Y.C. / Capitl',
  VALID_FROM  TIMESTAMP_NTZ NOT NULL,
  VALID_TO    TIMESTAMP_NTZ NOT NULL DEFAULT '9999-12-31'::TIMESTAMP_NTZ,
  IS_CURRENT  BOOLEAN       NOT NULL,
  SOURCE_FILE VARCHAR(300),
  LOADED_AT   TIMESTAMP_NTZ,
  UPDATED_AT  TIMESTAMP_NTZ,
  PRIMARY KEY (ZONE_SK),
  UNIQUE (PTID, VALID_FROM)
) COMMENT = 'NYISO load zones, SCD2 from ref.nyiso_zone';

CREATE TABLE IF NOT EXISTS GRIDWATCH.DW.DIM_PRICE_NODE (
  NODE_SK        NUMBER IDENTITY(1, 1) ORDER NOT NULL,
  PTID           NUMBER(10,0)  NOT NULL COMMENT 'NYISO point ID (natural key)',
  NODE_NAME      VARCHAR(100),
  LEVEL          VARCHAR(10)   COMMENT 'zone | gen',
  FIRST_SEEN_UTC TIMESTAMP_NTZ COMMENT 'First hour of this version in FACT_NODE_PRICE_HOUR',
  LAST_SEEN_UTC  TIMESTAMP_NTZ COMMENT 'Last hour of this version in FACT_NODE_PRICE_HOUR',
  VALID_FROM     TIMESTAMP_NTZ NOT NULL,
  VALID_TO       TIMESTAMP_NTZ NOT NULL DEFAULT '9999-12-31'::TIMESTAMP_NTZ,
  IS_CURRENT     BOOLEAN       NOT NULL,
  SOURCE_FILE    VARCHAR(300),
  LOADED_AT      TIMESTAMP_NTZ,
  UPDATED_AT     TIMESTAMP_NTZ,
  PRIMARY KEY (NODE_SK),
  UNIQUE (PTID, VALID_FROM)
) COMMENT = 'NYISO price nodes (zones + generators), SCD2 from ref.price_node';

CREATE TABLE IF NOT EXISTS GRIDWATCH.DW.DIM_WEATHER_POINT (
  POINT_SK     NUMBER IDENTITY(1, 1) ORDER NOT NULL,
  POINT_ID     VARCHAR(40)  NOT NULL COMMENT 'natural key',
  PLACE_NAME   VARCHAR(200),
  STATE        VARCHAR(2),
  LAT          FLOAT,
  LON          FLOAT,
  CENSUS_GEOID VARCHAR(20),
  SOURCE_FILE  VARCHAR(300),
  LOADED_AT    TIMESTAMP_NTZ,
  UPDATED_AT   TIMESTAMP_NTZ,
  PRIMARY KEY (POINT_SK),
  UNIQUE (POINT_ID)
) COMMENT = 'Weather points (Census places), SCD1: a fixed lat/lon is corrected in place';

CREATE TABLE IF NOT EXISTS GRIDWATCH.DW.BRIDGE_BA_WEATHER (
  BA_SK          NUMBER        NOT NULL COMMENT 'DIM_BA version valid at VALID_FROM',
  POINT_SK       NUMBER        NOT NULL,
  VALID_FROM     TIMESTAMP_NTZ NOT NULL,
  BA_CODE        VARCHAR(10)   NOT NULL,
  POINT_ID       VARCHAR(40)   NOT NULL,
  POPULATION     NUMBER(12,0),
  WEIGHT         FLOAT         COMMENT 'Population share; weights per BA sum to 1',
  CENSUS_VINTAGE NUMBER(4,0),
  VALID_TO       TIMESTAMP_NTZ NOT NULL DEFAULT '9999-12-31'::TIMESTAMP_NTZ,
  IS_CURRENT     BOOLEAN       NOT NULL,
  SOURCE_FILE    VARCHAR(300),
  LOADED_AT      TIMESTAMP_NTZ,
  UPDATED_AT     TIMESTAMP_NTZ,
  PRIMARY KEY (BA_SK, POINT_SK, VALID_FROM),
  UNIQUE (BA_CODE, POINT_ID, VALID_FROM)
) COMMENT = 'BA -> weather point population weights, SCD2 from ref.ba_weather_weight';

-- Unknown members (SK = -1). Identity columns accept explicit values.
MERGE INTO GRIDWATCH.DW.DIM_BA t
USING (SELECT -1 AS sk) s ON t.BA_SK = s.sk
WHEN NOT MATCHED THEN INSERT (BA_SK, BA_CODE, BA_NAME, VALID_FROM, VALID_TO, IS_CURRENT, IS_LATEST)
  VALUES (-1, '?', 'Unknown', '1900-01-01'::TIMESTAMP_NTZ, '9999-12-31'::TIMESTAMP_NTZ, TRUE, TRUE);
-- IS_LATEST for rows that existed before the column (same rule as OPS.LOAD_REFERENCE; the unknown
-- member is the only row of code '?', so it is latest). Touches only rows whose value changes,
-- and leaves UPDATED_AT alone (it drives OPS.RESOLVE_FACT_KEYS, which IS_LATEST does not affect).
UPDATE GRIDWATCH.DW.DIM_BA t
SET IS_LATEST = s.IS_LATEST
FROM (
  SELECT BA_SK,
         ROW_NUMBER() OVER (PARTITION BY BA_CODE ORDER BY VALID_FROM DESC, BA_SK DESC) = 1
           AS IS_LATEST
  FROM GRIDWATCH.DW.DIM_BA
) s
WHERE t.BA_SK = s.BA_SK AND NOT EQUAL_NULL(t.IS_LATEST, s.IS_LATEST);
MERGE INTO GRIDWATCH.DW.DIM_NYISO_ZONE t
USING (SELECT -1 AS sk) s ON t.ZONE_SK = s.sk
WHEN NOT MATCHED THEN INSERT (ZONE_SK, PTID, ZONE_NAME, VALID_FROM, VALID_TO, IS_CURRENT)
  VALUES (-1, -1, 'Unknown', '1900-01-01'::TIMESTAMP_NTZ, '9999-12-31'::TIMESTAMP_NTZ, TRUE);
MERGE INTO GRIDWATCH.DW.DIM_PRICE_NODE t
USING (SELECT -1 AS sk) s ON t.NODE_SK = s.sk
WHEN NOT MATCHED THEN INSERT (NODE_SK, PTID, NODE_NAME, VALID_FROM, VALID_TO, IS_CURRENT)
  VALUES (-1, -1, 'Unknown', '1900-01-01'::TIMESTAMP_NTZ, '9999-12-31'::TIMESTAMP_NTZ, TRUE);
MERGE INTO GRIDWATCH.DW.DIM_WEATHER_POINT t
USING (SELECT -1 AS sk) s ON t.POINT_SK = s.sk
WHEN NOT MATCHED THEN INSERT (POINT_SK, POINT_ID, PLACE_NAME) VALUES (-1, '?', 'Unknown');

-- ------------------------------------------------------------------ SK lookups (OPS, internal)
-- The fact loads resolve SKs with VALID_FROM <= HOUR_START_UTC < VALID_TO. One exception: the
-- FIRST version of each natural key also covers every earlier hour (LOOKUP_FROM = 1900-01-01).
-- Reason: Cloud SQL seeds reference rows in 2026, but they describe BAs and zones that already
-- existed in 2005-2026, and the history facts must not all fall into the unknown member.
CREATE OR REPLACE VIEW GRIDWATCH.OPS.LKP_BA AS
SELECT BA_SK, BA_CODE, TIME_ZONE, IS_REGION, VALID_FROM, VALID_TO,
       IFF(ROW_NUMBER() OVER (PARTITION BY BA_CODE ORDER BY VALID_FROM) = 1,
           '1900-01-01'::TIMESTAMP_NTZ, VALID_FROM) AS LOOKUP_FROM,
       VALID_TO AS LOOKUP_TO
FROM GRIDWATCH.DW.DIM_BA
WHERE BA_SK > 0;

CREATE OR REPLACE VIEW GRIDWATCH.OPS.LKP_ZONE AS
SELECT ZONE_SK, PTID, ZONE_NAME, ISOLF_NAME, VALID_FROM, VALID_TO,
       IFF(ROW_NUMBER() OVER (PARTITION BY PTID ORDER BY VALID_FROM) = 1,
           '1900-01-01'::TIMESTAMP_NTZ, VALID_FROM) AS LOOKUP_FROM,
       VALID_TO AS LOOKUP_TO
FROM GRIDWATCH.DW.DIM_NYISO_ZONE
WHERE ZONE_SK > 0;

CREATE OR REPLACE VIEW GRIDWATCH.OPS.LKP_NODE AS
SELECT NODE_SK, PTID, NODE_NAME, LEVEL, VALID_FROM, VALID_TO,
       IFF(ROW_NUMBER() OVER (PARTITION BY PTID ORDER BY VALID_FROM) = 1,
           '1900-01-01'::TIMESTAMP_NTZ, VALID_FROM) AS LOOKUP_FROM,
       VALID_TO AS LOOKUP_TO
FROM GRIDWATCH.DW.DIM_PRICE_NODE
WHERE NODE_SK > 0;
