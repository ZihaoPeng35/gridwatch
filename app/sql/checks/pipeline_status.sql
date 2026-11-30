-- Check: is the whole pipeline running now? The newest activity of each stage, source to app.
-- Grain of the result: one row per pipeline stage (4 rows), in pipeline order.
-- Binds: none
-- Why it is correct:
-- * Every stage leaves a timestamp in the warehouse: the newest source interval the stream saw
--   (FACT_STREAM_BATCH.MAX_EVENT_UTC, only batches whose newest event is not after their
--   processing time: the day-ahead and look-ahead feeds post intervals that have not happened
--   yet, e.g. isolf up to a week ahead), the newest micro-batch Databricks processed
--   (PROCESSED_UTC), the newest Snowflake MERGE (OPS.LOAD_LOG.LOADED_AT; ROWS_MERGED is NULL
--   for a failed load) and the newest hour the app serves (same rule as q4_live: BA and zone
--   facts with an actual value).
-- * The page compares them with the wall clock: four recent timestamps, in pipeline order, mean
--   data is flowing end to end right now. ACTIVITY counts the hour (24 h for the panel) before
--   each stage's newest timestamp, so it stays meaningful after the stream is shut down.
WITH b AS (
    SELECT
        MAX(s.PROCESSED_UTC) AS LAST_UTC,
        MAX(IFF(s.MAX_EVENT_UTC <= s.PROCESSED_UTC, s.MAX_EVENT_UTC, NULL)) AS LAST_EVENT_UTC
    FROM GRIDWATCH.DW.FACT_STREAM_BATCH s
),
src AS (
    SELECT b.LAST_EVENT_UTC AS LAST_UTC, COUNT(DISTINCT s.STREAM) AS ACTIVITY
    FROM b
    JOIN GRIDWATCH.DW.FACT_STREAM_BATCH s ON s.PROCESSED_UTC > DATEADD(hour, -1, b.LAST_UTC)
    GROUP BY b.LAST_EVENT_UTC
),
proc AS (
    SELECT
        b.LAST_UTC,
        SUM(s.ROWS_IN) AS ACTIVITY,
        -- lag of the newest batch of measured (not forecast) data
        MAX_BY(s.LAG_SECONDS, IFF(s.MAX_EVENT_UTC <= s.PROCESSED_UTC, s.PROCESSED_UTC, NULL))
            AS LAG_SECONDS
    FROM b
    JOIN GRIDWATCH.DW.FACT_STREAM_BATCH s ON s.PROCESSED_UTC > DATEADD(hour, -1, b.LAST_UTC)
    GROUP BY b.LAST_UTC
),
ld AS (
    SELECT MAX(g.LOADED_AT) AS LAST_UTC
    FROM GRIDWATCH.OPS.LOAD_LOG g
    WHERE g.ROWS_MERGED IS NOT NULL
),
load_act AS (
    SELECT ld.LAST_UTC, SUM(g.ROWS_MERGED) AS ACTIVITY
    FROM ld
    JOIN GRIDWATCH.OPS.LOAD_LOG g
      ON g.ROWS_MERGED IS NOT NULL AND g.LOADED_AT > DATEADD(hour, -1, ld.LAST_UTC)
    GROUP BY ld.LAST_UTC
),
srv AS (
    SELECT GREATEST(
        COALESCE((SELECT MAX(f.HOUR_START_UTC) FROM GRIDWATCH.DW.FACT_BA_HOUR f
                  WHERE f.DEMAND_MW IS NOT NULL), TO_TIMESTAMP_NTZ('1970-01-01')),
        COALESCE((SELECT MAX(z.HOUR_START_UTC) FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR z
                  WHERE z.ACTUAL_MW IS NOT NULL), TO_TIMESTAMP_NTZ('1970-01-01'))
    ) AS LAST_UTC
),
srv_act AS (
    SELECT srv.LAST_UTC, COUNT(a.ENTITY) AS ACTIVITY
    FROM srv
    LEFT JOIN GRIDWATCH.DW.FACT_LIVE_ALERT a
      ON a.HOUR_START_UTC > DATEADD(hour, -24, srv.LAST_UTC)
    GROUP BY srv.LAST_UTC
)
SELECT
    1 AS STAGE_KEY,
    'Sources to landing' AS STAGE,
    'Cloud Run pollers, Cloud Storage, Pub/Sub' AS TOOL,
    src.LAST_UTC,
    src.ACTIVITY,
    'feeds that delivered data in the last hour' AS ACTIVITY_LABEL,
    CAST(NULL AS FLOAT) AS LAG_SECONDS
FROM src
UNION ALL
SELECT
    2, 'Processing', 'Databricks Structured Streaming', proc.LAST_UTC, proc.ACTIVITY,
    'rows processed in the last hour', proc.LAG_SECONDS
FROM proc
UNION ALL
SELECT
    3, 'Warehouse load', 'Snowflake MERGE task', load_act.LAST_UTC, load_act.ACTIVITY,
    'rows merged in the last hour', CAST(NULL AS FLOAT)
FROM load_act
UNION ALL
SELECT
    4, 'Serving', 'Streamlit and Claude (MCP)', srv_act.LAST_UTC, srv_act.ACTIVITY,
    'flagged hours on the live panel (24 h)', CAST(NULL AS FLOAT)
FROM srv_act
ORDER BY STAGE_KEY
