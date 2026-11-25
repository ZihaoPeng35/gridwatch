-- SCD2 write path for the ref schema. Idempotent: CREATE OR REPLACE everywhere.
--
-- All writes go through ref.upsert_* / ref.retire_*. The SCD2 rule lives once, in
-- ref.scd2_upsert / ref.scd2_close; the typed wrappers only name the key and the attributes.
--
-- ref.scd2_upsert(table, key, attrs, as_of[, extra]) looks at the version that covers as_of
-- (valid_from <= as_of < valid_to) and returns what it did:
--   'unchanged'  that version already has these attributes -> no write. Re-running a seed,
--                including one with historical as_of values, is therefore a no-op.
--   'changed'    the covering version is current and differs -> close it at as_of
--                (valid_to = as_of, is_current = false) and insert the new version.
--   'corrected'  the current version starts exactly at as_of -> fix it in place (a zero-length
--                version would be meaningless; this is how a typo in a seed is repaired).
--   'inserted'   no version covers as_of (new key, or a key coming back after retirement).
-- It raises instead of guessing when a change would rewrite closed history (as_of falls in a
-- closed version, or before the first version of the key).
-- `extra` columns are stored but not compared (lineage such as `source`).

CREATE OR REPLACE FUNCTION ref._key_predicate(p_key jsonb) RETURNS text
    LANGUAGE sql IMMUTABLE
    AS $$
        -- "t.ba_code = 'NYIS' AND ..."; the untyped literal is coerced to the column type,
        -- so integer keys (ptid) compare as integers and can use the index.
        SELECT string_agg(format('t.%I = %L', k, v), ' AND ' ORDER BY k)
        FROM jsonb_each_text(p_key) AS e(k, v)
    $$;

CREATE OR REPLACE FUNCTION ref._lock_key(p_table regclass, p_key jsonb) RETURNS void
    LANGUAGE sql
    AS $$
        -- Two loaders racing on one key would both see "no current row"; serialize them.
        SELECT pg_advisory_xact_lock(hashtextextended(p_table::text || p_key::text, 0))
    $$;

CREATE OR REPLACE FUNCTION ref.scd2_upsert(
    p_table regclass,
    p_key   jsonb,
    p_attrs jsonb,
    p_as_of timestamptz,
    p_extra jsonb DEFAULT '{}'::jsonb
) RETURNS text
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_pred   text := ref._key_predicate(p_key);
    v_cover  jsonb;
    v_later  boolean;
    v_cols   text;
    v_result text;
BEGIN
    IF p_as_of IS NULL OR p_as_of >= ref.open_end() THEN
        RAISE EXCEPTION 'scd2_upsert %: invalid as_of %', p_table, p_as_of;
    END IF;
    IF v_pred IS NULL THEN
        RAISE EXCEPTION 'scd2_upsert %: empty key', p_table;
    END IF;
    PERFORM ref._lock_key(p_table, p_key);

    EXECUTE format(
        'SELECT to_jsonb(t) FROM %s t WHERE %s AND t.valid_from <= $1 AND $1 < t.valid_to',
        p_table, v_pred)
    INTO v_cover USING p_as_of;

    IF v_cover IS NOT NULL THEN
        IF NOT EXISTS (
            SELECT 1 FROM jsonb_each(p_attrs) AS a(k, v) WHERE v_cover -> a.k IS DISTINCT FROM a.v
        ) THEN
            RETURN 'unchanged';
        END IF;
        IF NOT (v_cover ->> 'is_current')::boolean THEN
            RAISE EXCEPTION 'scd2_upsert % %: as_of % falls in closed version [% , %); '
                'rewriting history is not supported',
                p_table, p_key, p_as_of, v_cover ->> 'valid_from', v_cover ->> 'valid_to';
        END IF;
        IF (v_cover ->> 'valid_from')::timestamptz = p_as_of THEN
            SELECT string_agg(quote_ident(k), ', ') INTO v_cols
            FROM jsonb_object_keys(p_attrs || p_extra) AS k;
            EXECUTE format(
                'UPDATE %1$s t SET (%2$s) = (SELECT %2$s FROM jsonb_populate_record(NULL::%1$s, $1))'
                ' WHERE %3$s AND t.is_current',
                p_table, v_cols, v_pred)
            USING p_attrs || p_extra;
            RETURN 'corrected';
        END IF;
        EXECUTE format(
            'UPDATE %s t SET valid_to = $1, is_current = false WHERE %s AND t.is_current',
            p_table, v_pred)
        USING p_as_of;
        v_result := 'changed';
    ELSE
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM %s t WHERE %s AND t.valid_from > $1)',
                       p_table, v_pred)
        INTO v_later USING p_as_of;
        IF v_later THEN
            RAISE EXCEPTION 'scd2_upsert % %: as_of % is before existing history', p_table, p_key,
                p_as_of;
        END IF;
        v_result := 'inserted';
    END IF;

    EXECUTE format('INSERT INTO %1$s SELECT * FROM jsonb_populate_record(NULL::%1$s, $1)', p_table)
    USING p_key || p_extra || p_attrs || jsonb_build_object(
        'valid_from', p_as_of, 'valid_to', ref.open_end(), 'is_current', true);
    RETURN v_result;
END
$$;

CREATE OR REPLACE FUNCTION ref.scd2_close(p_table regclass, p_key jsonb, p_as_of timestamptz)
RETURNS text
    LANGUAGE plpgsql
    AS $$
-- Close the current version without a successor (the entity was retired / removed).
-- 'closed' when a current version was closed; 'unchanged' when the key has no current version
-- (already retired; re-running is a no-op). Raises for an unknown key or an as_of that is not
-- after the start of the current version.
DECLARE
    v_pred  text := ref._key_predicate(p_key);
    v_cur   jsonb;
    v_any   boolean;
BEGIN
    IF p_as_of IS NULL OR p_as_of >= ref.open_end() THEN
        RAISE EXCEPTION 'scd2_close %: invalid as_of %', p_table, p_as_of;
    END IF;
    PERFORM ref._lock_key(p_table, p_key);
    EXECUTE format('SELECT to_jsonb(t) FROM %s t WHERE %s AND t.is_current', p_table, v_pred)
    INTO v_cur;
    IF v_cur IS NULL THEN
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM %s t WHERE %s)', p_table, v_pred) INTO v_any;
        IF NOT v_any THEN
            RAISE EXCEPTION 'scd2_close % %: unknown key', p_table, p_key;
        END IF;
        RETURN 'unchanged';
    END IF;
    IF p_as_of <= (v_cur ->> 'valid_from')::timestamptz THEN
        RAISE EXCEPTION 'scd2_close % %: as_of % is not after valid_from %', p_table, p_key,
            p_as_of, v_cur ->> 'valid_from';
    END IF;
    EXECUTE format('UPDATE %s t SET valid_to = $1, is_current = false WHERE %s AND t.is_current',
                   p_table, v_pred)
    USING p_as_of;
    RETURN 'closed';
END
$$;

-- ---------------------------------------------------------------- typed wrappers

CREATE OR REPLACE FUNCTION ref.upsert_balancing_authority(
    p_ba_code            text,
    p_ba_name            text,
    p_region_code        text,
    p_time_zone          text,
    p_publishes_forecast boolean,
    p_is_region          boolean,
    p_source             text,
    p_as_of              timestamptz DEFAULT now()
) RETURNS text
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM now() AT TIME ZONE p_time_zone;  -- raises "time zone ... not recognized"
    RETURN ref.scd2_upsert(
        'ref.balancing_authority',
        jsonb_build_object('ba_code', p_ba_code),
        jsonb_build_object('ba_name', p_ba_name, 'region_code', p_region_code,
                           'time_zone', p_time_zone, 'publishes_forecast', p_publishes_forecast,
                           'is_region', p_is_region),
        p_as_of,
        jsonb_build_object('source', p_source));
END
$$;

CREATE OR REPLACE FUNCTION ref.upsert_nyiso_zone(
    p_ptid       integer,
    p_zone_name  text,
    p_isolf_name text,
    p_as_of      timestamptz DEFAULT now()
) RETURNS text
    LANGUAGE sql
    AS $$
        SELECT ref.scd2_upsert(
            'ref.nyiso_zone',
            jsonb_build_object('ptid', p_ptid),
            jsonb_build_object('zone_name', p_zone_name, 'isolf_name', p_isolf_name),
            p_as_of)
    $$;

CREATE OR REPLACE FUNCTION ref.upsert_price_node(
    p_ptid      integer,
    p_node_name text,
    p_level     text,
    p_as_of     timestamptz DEFAULT now()
) RETURNS text
    LANGUAGE sql
    AS $$
        SELECT ref.scd2_upsert(
            'ref.price_node',
            jsonb_build_object('ptid', p_ptid),
            jsonb_build_object('node_name', p_node_name, 'level', p_level),
            p_as_of)
    $$;

CREATE OR REPLACE FUNCTION ref.upsert_ba_weather_weight(
    p_ba_code        text,
    p_point_id       text,
    p_population     bigint,
    p_weight         numeric,
    p_census_vintage integer,
    p_as_of          timestamptz DEFAULT now()
) RETURNS text
    LANGUAGE sql
    AS $$
        -- Round to the column scale first, or 0.123456789 would never compare equal to the
        -- stored 0.12345679 and every re-run would open a new version.
        SELECT ref.scd2_upsert(
            'ref.ba_weather_weight',
            jsonb_build_object('ba_code', p_ba_code, 'point_id', p_point_id),
            jsonb_build_object('population', p_population,
                               'weight', round(p_weight, 8),
                               'census_vintage', p_census_vintage),
            p_as_of)
    $$;

-- SCD1: weather points are fixed locations; a correction overwrites in place.
CREATE OR REPLACE FUNCTION ref.upsert_weather_point(
    p_point_id     text,
    p_place_name   text,
    p_state        text,
    p_lat          double precision,
    p_lon          double precision,
    p_census_geoid text
) RETURNS text
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_old ref.weather_point%ROWTYPE;
BEGIN
    SELECT * INTO v_old FROM ref.weather_point WHERE point_id = p_point_id FOR UPDATE;
    IF NOT FOUND THEN
        INSERT INTO ref.weather_point
        VALUES (p_point_id, p_place_name, p_state, p_lat, p_lon, p_census_geoid);
        RETURN 'inserted';
    END IF;
    IF (v_old.place_name, v_old.state, v_old.lat, v_old.lon, v_old.census_geoid)
       IS NOT DISTINCT FROM (p_place_name, p_state::char(2), p_lat, p_lon, p_census_geoid) THEN
        RETURN 'unchanged';
    END IF;
    UPDATE ref.weather_point
    SET place_name = p_place_name, state = p_state, lat = p_lat, lon = p_lon,
        census_geoid = p_census_geoid
    WHERE point_id = p_point_id;
    RETURN 'updated';
END
$$;

CREATE OR REPLACE FUNCTION ref.retire_balancing_authority(p_ba_code text,
                                                          p_as_of timestamptz DEFAULT now())
RETURNS text LANGUAGE sql AS $$
    SELECT ref.scd2_close('ref.balancing_authority', jsonb_build_object('ba_code', p_ba_code),
                          p_as_of)
$$;

CREATE OR REPLACE FUNCTION ref.retire_nyiso_zone(p_ptid integer, p_as_of timestamptz DEFAULT now())
RETURNS text LANGUAGE sql AS $$
    SELECT ref.scd2_close('ref.nyiso_zone', jsonb_build_object('ptid', p_ptid), p_as_of)
$$;

CREATE OR REPLACE FUNCTION ref.retire_price_node(p_ptid integer, p_as_of timestamptz DEFAULT now())
RETURNS text LANGUAGE sql AS $$
    SELECT ref.scd2_close('ref.price_node', jsonb_build_object('ptid', p_ptid), p_as_of)
$$;

CREATE OR REPLACE FUNCTION ref.retire_ba_weather_weight(p_ba_code text, p_point_id text,
                                                        p_as_of timestamptz DEFAULT now())
RETURNS text LANGUAGE sql AS $$
    SELECT ref.scd2_close('ref.ba_weather_weight',
                          jsonb_build_object('ba_code', p_ba_code, 'point_id', p_point_id),
                          p_as_of)
$$;

-- ---------------------------------------------------------------- weights sum to 1
-- Checked at COMMIT (deferred), because replacing a vintage closes and inserts rows one at a
-- time and the sum is only right again at the end of the transaction.

CREATE OR REPLACE FUNCTION ref.check_ba_weight_sum() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_ba  text := CASE WHEN TG_OP = 'DELETE' THEN OLD.ba_code ELSE NEW.ba_code END;
    v_n   integer;
    v_sum numeric;
BEGIN
    SELECT count(*), coalesce(sum(weight), 0) INTO v_n, v_sum
    FROM ref.ba_weather_weight WHERE ba_code = v_ba AND is_current;
    IF v_n > 0 AND abs(v_sum - 1) > 0.0001 THEN
        RAISE EXCEPTION 'current weights of BA % sum to % over % points (must be 1)',
            v_ba, v_sum, v_n;
    END IF;
    RETURN NULL;
END
$$;

-- CREATE OR REPLACE is not available for constraint triggers: drop and re-create.
DROP TRIGGER IF EXISTS ba_weight_sum_is_one ON ref.ba_weather_weight;
CREATE CONSTRAINT TRIGGER ba_weight_sum_is_one
    AFTER INSERT OR UPDATE OR DELETE ON ref.ba_weather_weight
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ref.check_ba_weight_sum();
