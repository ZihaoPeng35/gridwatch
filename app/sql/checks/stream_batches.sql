-- Check: is the stream alive? Micro-batches per stream and hour, with rows and lag.
-- Grain of the result: one row per stream x UTC hour of processing, last :hours hours of batches.
-- Binds: :hours   how far back from the newest batch to look
-- Why it is correct:
-- * FACT_STREAM_BATCH has one row per foreachBatch (key STREAM, BATCH_ID). Counting rows per hour
--   gives batches per hour (~12 at a 5-minute schedule); ROWS_IN etc. are summed, lag is averaged
--   and its max reported, since one slow batch matters more than the mean.
-- * Anchored on the newest batch, so it still shows the live window after shutdown.
WITH last_batch AS (
    SELECT MAX(s.PROCESSED_UTC) AS LAST_UTC FROM GRIDWATCH.DW.FACT_STREAM_BATCH s
)
SELECT
    s.STREAM,
    DATE_TRUNC('hour', s.PROCESSED_UTC) AS HOUR_UTC,
    COUNT(*) AS N_BATCHES,
    SUM(s.ROWS_IN) AS ROWS_IN,
    SUM(s.ROWS_INSERTED) AS ROWS_INSERTED,
    SUM(s.ROWS_UPDATED) AS ROWS_UPDATED,
    MAX(s.MAX_EVENT_UTC) AS MAX_EVENT_UTC,
    AVG(s.LAG_SECONDS) AS AVG_LAG_SECONDS,
    MAX(s.LAG_SECONDS) AS MAX_LAG_SECONDS
FROM GRIDWATCH.DW.FACT_STREAM_BATCH s
CROSS JOIN last_batch lb
WHERE s.PROCESSED_UTC > DATEADD(hour, -(:hours), lb.LAST_UTC)
GROUP BY s.STREAM, DATE_TRUNC('hour', s.PROCESSED_UTC)
ORDER BY s.STREAM, HOUR_UTC
