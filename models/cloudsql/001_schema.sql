-- GridWatch reference schema (Cloud SQL for PostgreSQL 16). Idempotent: safe to re-run.
-- Contract: docs/interfaces.md, "Cloud SQL reference schema (ref)".
--
-- SCD2 conventions (shared with Snowflake DW dims):
--   valid_from  inclusive start of the version (UTC)
--   valid_to    exclusive end; ref.open_end() = 9999-12-31 while the version is open
--   is_current  true exactly when valid_to = ref.open_end()
-- Guarantees enforced by the database, not by the loader:
--   * one current row per natural key            (partial unique index)
--   * versions of one key never overlap in time  (exclusion constraint, btree_gist)
--   * current weights of a BA sum to 1           (deferred constraint trigger, 002)

CREATE EXTENSION IF NOT EXISTS btree_gist;  -- allow-listed on Cloud SQL; needed for "key WITH ="

CREATE SCHEMA IF NOT EXISTS ref;

CREATE OR REPLACE FUNCTION ref.open_end() RETURNS timestamptz
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    AS $$ SELECT timestamptz '9999-12-31 00:00:00+00' $$;

-- ---------------------------------------------------------------- balancing_authority (SCD2)
CREATE TABLE IF NOT EXISTS ref.balancing_authority (
    ba_code            text        NOT NULL CHECK (ba_code ~ '^[A-Z0-9]{2,8}$'),
    valid_from         timestamptz NOT NULL,
    ba_name            text        NOT NULL,
    region_code        text        NOT NULL,
    time_zone          text        NOT NULL,  -- IANA name; validated in the upsert function
    publishes_forecast boolean     NOT NULL,
    is_region          boolean     NOT NULL,
    valid_to           timestamptz NOT NULL DEFAULT ref.open_end(),
    is_current         boolean     NOT NULL DEFAULT true,
    source             text        NOT NULL,  -- lineage only; a source change is not a new version
    PRIMARY KEY (ba_code, valid_from),
    CONSTRAINT ba_valid_range CHECK (valid_from < valid_to),
    CONSTRAINT ba_current_is_open CHECK (is_current = (valid_to = ref.open_end())),
    CONSTRAINT ba_no_overlap EXCLUDE USING gist
        (ba_code WITH =, tstzrange(valid_from, valid_to) WITH &&)
);
CREATE UNIQUE INDEX IF NOT EXISTS balancing_authority_one_current
    ON ref.balancing_authority (ba_code) WHERE is_current;

-- ---------------------------------------------------------------- nyiso_zone (SCD2)
CREATE TABLE IF NOT EXISTS ref.nyiso_zone (
    ptid       integer     NOT NULL CHECK (ptid > 0),
    valid_from timestamptz NOT NULL,
    zone_name  text        NOT NULL,  -- pal spelling: CAPITL ... N.Y.C.
    isolf_name text        NOT NULL,  -- isolf column header: Capitl ... N.Y.C.
    valid_to   timestamptz NOT NULL DEFAULT ref.open_end(),
    is_current boolean     NOT NULL DEFAULT true,
    PRIMARY KEY (ptid, valid_from),
    CONSTRAINT zone_valid_range CHECK (valid_from < valid_to),
    CONSTRAINT zone_current_is_open CHECK (is_current = (valid_to = ref.open_end())),
    CONSTRAINT zone_no_overlap EXCLUDE USING gist
        (ptid WITH =, tstzrange(valid_from, valid_to) WITH &&)
);
CREATE UNIQUE INDEX IF NOT EXISTS nyiso_zone_one_current
    ON ref.nyiso_zone (ptid) WHERE is_current;

-- ---------------------------------------------------------------- price_node (SCD2)
CREATE TABLE IF NOT EXISTS ref.price_node (
    ptid       integer     NOT NULL CHECK (ptid > 0),
    valid_from timestamptz NOT NULL,
    node_name  text        NOT NULL,
    level      text        NOT NULL CHECK (level IN ('zone', 'gen')),
    valid_to   timestamptz NOT NULL DEFAULT ref.open_end(),
    is_current boolean     NOT NULL DEFAULT true,
    PRIMARY KEY (ptid, valid_from),
    CONSTRAINT node_valid_range CHECK (valid_from < valid_to),
    CONSTRAINT node_current_is_open CHECK (is_current = (valid_to = ref.open_end())),
    CONSTRAINT node_no_overlap EXCLUDE USING gist
        (ptid WITH =, tstzrange(valid_from, valid_to) WITH &&)
);
CREATE UNIQUE INDEX IF NOT EXISTS price_node_one_current
    ON ref.price_node (ptid) WHERE is_current;

-- ---------------------------------------------------------------- weather_point (SCD1)
CREATE TABLE IF NOT EXISTS ref.weather_point (
    point_id     text             PRIMARY KEY CHECK (point_id ~ '^[A-Za-z0-9_.-]+$'),
    place_name   text             NOT NULL,
    state        char(2)          NOT NULL,
    lat          double precision NOT NULL CHECK (lat BETWEEN 18 AND 72),     -- U.S. incl. AK/HI
    lon          double precision NOT NULL CHECK (lon BETWEEN -180 AND -65),
    census_geoid text             NOT NULL UNIQUE CHECK (census_geoid ~ '^[0-9]{7}$')
);

-- ---------------------------------------------------------------- ba_weather_weight (SCD2)
CREATE TABLE IF NOT EXISTS ref.ba_weather_weight (
    ba_code        text          NOT NULL,
    point_id       text          NOT NULL REFERENCES ref.weather_point (point_id),
    valid_from     timestamptz   NOT NULL,
    population     bigint        NOT NULL CHECK (population > 0),
    weight         numeric(10,8) NOT NULL CHECK (weight > 0 AND weight <= 1),
    census_vintage smallint      NOT NULL CHECK (census_vintage BETWEEN 2010 AND 2100),
    valid_to       timestamptz   NOT NULL DEFAULT ref.open_end(),
    is_current     boolean       NOT NULL DEFAULT true,
    PRIMARY KEY (ba_code, point_id, valid_from),
    CONSTRAINT weight_valid_range CHECK (valid_from < valid_to),
    CONSTRAINT weight_current_is_open CHECK (is_current = (valid_to = ref.open_end())),
    CONSTRAINT weight_no_overlap EXCLUDE USING gist
        (ba_code WITH =, point_id WITH =, tstzrange(valid_from, valid_to) WITH &&)
);
CREATE UNIQUE INDEX IF NOT EXISTS ba_weather_weight_one_current
    ON ref.ba_weather_weight (ba_code, point_id) WHERE is_current;
CREATE INDEX IF NOT EXISTS ba_weather_weight_point ON ref.ba_weather_weight (point_id);
