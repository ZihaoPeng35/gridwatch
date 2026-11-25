-- Read-side views over the ref schema. Idempotent (CREATE OR REPLACE).

CREATE OR REPLACE VIEW ref.v_balancing_authority_current AS
SELECT ba_code, ba_name, region_code, time_zone, publishes_forecast, is_region, valid_from, source
FROM ref.balancing_authority WHERE is_current;

CREATE OR REPLACE VIEW ref.v_nyiso_zone_current AS
SELECT ptid, zone_name, isolf_name, valid_from FROM ref.nyiso_zone WHERE is_current;

CREATE OR REPLACE VIEW ref.v_price_node_current AS
SELECT ptid, node_name, level, valid_from FROM ref.price_node WHERE is_current;

CREATE OR REPLACE VIEW ref.v_ba_weather_current AS
SELECT w.ba_code, w.point_id, p.place_name, p.state, p.lat, p.lon,
       w.population, w.weight, w.census_vintage, w.valid_from
FROM ref.ba_weather_weight w
JOIN ref.weather_point p USING (point_id)
WHERE w.is_current;

-- Point-in-time weight sums: for every instant at which a BA's weights changed, the weights
-- valid at that instant must sum to 1. Covers closed history, not only the current set.
CREATE OR REPLACE VIEW ref.v_ba_weight_sum AS
WITH instants AS (
    SELECT DISTINCT ba_code, valid_from AS as_of FROM ref.ba_weather_weight
)
SELECT i.ba_code, i.as_of, count(*) AS n_points, sum(w.weight) AS weight_sum,
       abs(sum(w.weight) - 1) <= 0.0001 AS ok
FROM instants i
JOIN ref.ba_weather_weight w
  ON w.ba_code = i.ba_code AND w.valid_from <= i.as_of AND i.as_of < w.valid_to
GROUP BY i.ba_code, i.as_of;

-- One row per check; violations = 0 means the check passed. Feeds stage 3 reconciliation.
CREATE OR REPLACE VIEW ref.v_validation AS
SELECT 'ba_one_current_per_key' AS check_name, count(*) AS violations
FROM (SELECT ba_code FROM ref.balancing_authority WHERE is_current
      GROUP BY ba_code HAVING count(*) > 1) x
UNION ALL
SELECT 'weight_one_current_per_key', count(*)
FROM (SELECT ba_code, point_id FROM ref.ba_weather_weight WHERE is_current
      GROUP BY ba_code, point_id HAVING count(*) > 1) x
UNION ALL
SELECT 'weight_sum_is_one_at_every_change', count(*) FROM ref.v_ba_weight_sum WHERE NOT ok
UNION ALL
SELECT 'weight_ba_is_known', count(*)
FROM ref.ba_weather_weight w
WHERE NOT EXISTS (SELECT 1 FROM ref.balancing_authority b WHERE b.ba_code = w.ba_code)
UNION ALL
SELECT 'weight_ba_is_not_region', count(*)
FROM ref.ba_weather_weight w
JOIN ref.balancing_authority b
  ON b.ba_code = w.ba_code AND b.valid_from <= w.valid_from AND w.valid_from < b.valid_to
WHERE b.is_region
UNION ALL
SELECT 'forecasting_ba_has_current_weights', count(*)
FROM ref.balancing_authority b
WHERE b.is_current AND NOT b.is_region AND b.publishes_forecast
  AND NOT EXISTS (SELECT 1 FROM ref.ba_weather_weight w
                  WHERE w.ba_code = b.ba_code AND w.is_current)
UNION ALL
SELECT 'ba_time_zone_is_iana', count(*)
FROM ref.balancing_authority b
WHERE NOT EXISTS (SELECT 1 FROM pg_timezone_names z WHERE z.name = b.time_zone)
UNION ALL
SELECT 'nyiso_zone_count_is_11', abs(count(*) - 11) FROM ref.nyiso_zone WHERE is_current;
