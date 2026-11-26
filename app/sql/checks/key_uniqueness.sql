-- Check: keys are unique and the SCD2 joins the app relies on cannot multiply or lose fact rows.
-- Grain of the result: one row per check.
-- Binds: none
-- Why it is correct:
-- * The queries group facts on their natural key (BA_CODE) and label them with the LATEST DIM_BA
--   version (IS_LATEST). That join is only many-to-one, and loses no fact, if each code has
--   exactly one IS_LATEST row and it is the newest version. IS_CURRENT is NOT one per code: a
--   retired BA (OVEC, WAUE, ...) has only closed versions and no current row, which is correct
--   SCD2; a code may have at most one current row. The SCD2 versions of a code must not overlap
--   in time. These checks prove it on the loaded data: every VALUE must equal EXPECTED (0).
-- * Version resolution follows models/snowflake (OPS.LKP_BA): a fact's BA_SK is the version with
--   VALID_FROM <= hour < VALID_TO, except that the FIRST version of a code also covers all earlier
--   hours (reference rows were seeded in 2026 but describe BAs that existed since 2015).
-- * "Lost or multiplied" counts every fact row whose BA_CODE has 0 or > 1 IS_LATEST rows, so a
--   lost row and a doubled row cannot cancel out (a plain COUNT difference would let them).
-- * Facts on the unknown member (BA_SK = -1) are reported: they are hours whose BA is missing
--   from the reference data.
-- * TEMP_REGIME: the 7 bands must tile the temperature line (each LOW_F = previous HIGH_F).
WITH versions AS (
    SELECT
        b.BA_SK,
        b.BA_CODE,
        b.VALID_FROM,
        b.VALID_TO,
        b.IS_LATEST,
        ROW_NUMBER() OVER (PARTITION BY b.BA_CODE ORDER BY b.VALID_FROM) AS VERSION_NO,
        ROW_NUMBER() OVER (PARTITION BY b.BA_CODE ORDER BY b.VALID_FROM DESC, b.BA_SK DESC)
            AS VERSION_FROM_END
    FROM GRIDWATCH.DW.DIM_BA b
    WHERE b.BA_SK > 0
)
SELECT 'BA codes with != 1 IS_LATEST DIM_BA row' AS CHECK_NAME, COUNT(*) AS VALUE, 0 AS EXPECTED
FROM (
    SELECT b.BA_CODE
    FROM GRIDWATCH.DW.DIM_BA b
    WHERE b.BA_SK > 0
    GROUP BY b.BA_CODE
    HAVING SUM(IFF(COALESCE(b.IS_LATEST, FALSE), 1, 0)) <> 1
) x
UNION ALL
SELECT 'IS_LATEST DIM_BA rows that are not the newest version', COUNT(*), 0
FROM versions v
WHERE COALESCE(v.IS_LATEST, FALSE) <> (v.VERSION_FROM_END = 1)
UNION ALL
SELECT 'BA codes with > 1 IS_CURRENT DIM_BA row', COUNT(*), 0
FROM (
    SELECT b.BA_CODE
    FROM GRIDWATCH.DW.DIM_BA b
    WHERE b.BA_SK > 0
    GROUP BY b.BA_CODE
    HAVING SUM(IFF(b.IS_CURRENT, 1, 0)) > 1
) x
UNION ALL
SELECT 'Overlapping DIM_BA versions', COUNT(*), 0
FROM versions a
JOIN versions b
    ON a.BA_CODE = b.BA_CODE AND a.BA_SK < b.BA_SK
    AND a.VALID_FROM < b.VALID_TO AND b.VALID_FROM < a.VALID_TO
UNION ALL
SELECT 'Duplicate FACT_BA_HOUR keys (BA_CODE, hour)',
       COUNT(*) - COUNT(DISTINCT f.BA_CODE, f.HOUR_START_UTC), 0
FROM GRIDWATCH.DW.FACT_BA_HOUR f
UNION ALL
SELECT 'Fact rows lost or multiplied by the latest-version join',
       COALESCE(SUM(IFF(COALESCE(l.N_LATEST, 0) <> 1, fc.N_FACTS, 0)), 0), 0
FROM (
    SELECT f.BA_CODE, COUNT(*) AS N_FACTS
    FROM GRIDWATCH.DW.FACT_BA_HOUR f
    GROUP BY f.BA_CODE
) fc
LEFT JOIN (
    SELECT cur.BA_CODE, COUNT(*) AS N_LATEST
    FROM GRIDWATCH.DW.DIM_BA cur
    WHERE cur.IS_LATEST AND cur.BA_SK > 0
    GROUP BY cur.BA_CODE
) l ON l.BA_CODE = fc.BA_CODE
UNION ALL
SELECT 'Fact hours on a DIM_BA version not valid at that hour', COUNT(*), 0
FROM GRIDWATCH.DW.FACT_BA_HOUR f
JOIN versions v ON v.BA_SK = f.BA_SK
WHERE v.BA_CODE <> f.BA_CODE
   OR f.HOUR_START_UTC >= v.VALID_TO
   OR (f.HOUR_START_UTC < v.VALID_FROM AND v.VERSION_NO > 1)
UNION ALL
SELECT 'Fact hours on the unknown BA (BA_SK = -1)', COUNT(*), 0
FROM GRIDWATCH.DW.FACT_BA_HOUR f
WHERE f.BA_SK = -1
UNION ALL
SELECT 'Regional totals in FACT_BA_HOUR', COUNT(*), 0
FROM GRIDWATCH.DW.FACT_BA_HOUR f
JOIN GRIDWATCH.DW.DIM_BA cur ON cur.BA_CODE = f.BA_CODE AND cur.IS_LATEST AND cur.BA_SK > 0
WHERE COALESCE(cur.IS_REGION, FALSE)
UNION ALL
SELECT 'Duplicate FACT_NYISO_ZONE_HOUR keys (ZONE, hour)',
       COUNT(*) - COUNT(DISTINCT f.ZONE, f.HOUR_START_UTC), 0
FROM GRIDWATCH.DW.FACT_NYISO_ZONE_HOUR f
UNION ALL
SELECT 'DIM_TEMP_REGIME rows != 7 or bands not contiguous',
       ABS(COUNT(*) - 7) + SUM(IFF(g.PREV_HIGH IS NOT NULL AND g.LOW_F <> g.PREV_HIGH, 1, 0)), 0
FROM (
    SELECT r.LOW_F, LAG(r.HIGH_F) OVER (ORDER BY r.REGIME_KEY) AS PREV_HIGH
    FROM GRIDWATCH.DW.DIM_TEMP_REGIME r
) g
