"""Export lakehouse evidence from Databricks into docs/evidence/lake/ (run before teardown).

    python tools/export_lake_evidence.py [--profile a7]

Writes one JSON per check, plus summary.json:
- layer_counts   rows per Bronze/Silver/Gold table (medallion shape)
- stream_runs    per stream: micro-batches, rows in, inserts, updates, lag percentiles
- revisions      how often a value changed after first sight (Silver revision_count) and
                 sightings per key in Bronze: the evidence that MERGE/upsert was needed
- cross_source   EIA NYIS demand vs the sum of NYISO zone loads per hour (two independent
                 sources for the same grid; the numbers must agree)
"""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

from dbsql import run_sql  # tools/ is the script directory

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs" / "evidence" / "lake"
C = "workspace"

TABLES = {
    "bronze": ["nyiso_normalized", "eia_normalized"],
    "silver": [
        "eia_ba_hour", "nyiso_load_5min", "nyiso_load_forecast_hour", "nyiso_lbmp_5min",
        "nyiso_dam_lbmp_hour", "weather_hour",
    ],
    "gold": ["ba_hour", "nyiso_zone_hour", "node_price_hour", "ba_error_norm", "ba_quality",
             "live_alerts"],
}  # fmt: skip

QUERIES = {
    "stream_runs": f"""
SELECT stream, count(*) AS batches, sum(rows_in) AS rows_in, sum(rows_inserted) AS inserted,
       sum(rows_updated) AS updated, min(processed_utc) AS first_batch_utc,
       max(processed_utc) AS last_batch_utc,
       round(percentile_approx(lag_seconds, 0.5) / 60, 1) AS lag_p50_min,
       round(percentile_approx(lag_seconds, 0.9) / 60, 1) AS lag_p90_min
FROM {C}.gridwatch_ops.stream_batches GROUP BY stream ORDER BY stream""",
    "revisions": f"""
SELECT 'eia_ba_hour' AS t, count(*) AS keys, sum(CASE WHEN revision_count > 0 THEN 1 ELSE 0 END)
       AS revised_keys, max(revision_count) AS max_revisions
FROM {C}.gridwatch_silver.eia_ba_hour WHERE source = 'api'
UNION ALL
SELECT 'nyiso_lbmp_5min', count(*), sum(CASE WHEN revision_count > 0 THEN 1 ELSE 0 END),
       max(revision_count)
FROM {C}.gridwatch_silver.nyiso_lbmp_5min WHERE interval_end_utc >= TIMESTAMP '2026-11-16'
UNION ALL
SELECT 'nyiso_load_5min', count(*), sum(CASE WHEN revision_count > 0 THEN 1 ELSE 0 END),
       max(revision_count)
FROM {C}.gridwatch_silver.nyiso_load_5min WHERE interval_utc >= TIMESTAMP '2026-11-16'""",
    "bronze_sightings": f"""
SELECT dataset, count(*) AS sightings,
       count(DISTINCT concat(entity, '|', ts_utc)) AS distinct_keys,
       round(count(*) / count(DISTINCT concat(entity, '|', ts_utc)), 1) AS sightings_per_key,
       count(DISTINCT _file) AS file_versions
FROM {C}.gridwatch_bronze.nyiso_normalized GROUP BY dataset ORDER BY dataset""",
    "lookahead_price_revisions": f"""
WITH s AS (
  SELECT entity, ts_utc, lbmp_usd_mwh, is_lookahead, fetched_at_utc
  FROM {C}.gridwatch_bronze.nyiso_normalized WHERE dataset = 'realtime_zone'
), firsts AS (
  SELECT entity, ts_utc,
         max_by(lbmp_usd_mwh, fetched_at_utc) AS last_price,
         min_by(lbmp_usd_mwh, fetched_at_utc) AS first_price,
         bool_or(is_lookahead) AS was_lookahead
  FROM s GROUP BY entity, ts_utc
)
SELECT was_lookahead, count(*) AS intervals,
       sum(CASE WHEN first_price <> last_price THEN 1 ELSE 0 END) AS price_changed,
       round(avg(abs(last_price - first_price)), 2) AS mean_abs_change_usd
FROM firsts GROUP BY was_lookahead""",
    "cross_source": f"""
WITH ny AS (
  SELECT hour_start_utc, actual_mw FROM {C}.gridwatch_gold.nyiso_zone_hour
  WHERE zone = 'NYISO' AND n_intervals = 12
), eia AS (
  SELECT hour_start_utc, demand_mw FROM {C}.gridwatch_gold.ba_hour WHERE ba_code = 'NYIS'
)
-- EIA's raw demand has zero / negative outlier hours (see the EDA): reported, then excluded
SELECT count(*) AS hours, count_if(NOT coalesce(e.demand_mw > 0, false)) AS hours_no_eia_demand,
       round(avg(abs(e.demand_mw - n.actual_mw)) FILTER (WHERE e.demand_mw > 0), 1)
         AS mean_abs_diff_mw,
       round(avg(abs(e.demand_mw - n.actual_mw) / e.demand_mw) FILTER (WHERE e.demand_mw > 0)
         * 100, 3) AS mean_abs_diff_pct,
       round(percentile_approx(abs(e.demand_mw - n.actual_mw) / e.demand_mw, 0.5)
         FILTER (WHERE e.demand_mw > 0) * 100, 3) AS median_abs_diff_pct,
       round(percentile_approx(abs(e.demand_mw - n.actual_mw) / e.demand_mw, 0.99)
         FILTER (WHERE e.demand_mw > 0) * 100, 3) AS p99_abs_diff_pct,
       min(hour_start_utc) AS first_hour_utc, max(hour_start_utc) AS last_hour_utc
FROM eia e JOIN ny n USING (hour_start_utc)""",
}


def _rows(cols, rows):
    return [dict(zip(cols, r, strict=True)) for r in rows]


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--profile", default="a7")
    args = p.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    summary = {"exported_at_utc": datetime.now(UTC).isoformat(timespec="seconds")}

    union = " UNION ALL ".join(
        f"SELECT '{layer}' AS layer, '{t}' AS table_name, count(*) AS row_count "
        f"FROM {C}.gridwatch_{layer}.{t}"
        for layer, tables in TABLES.items()
        for t in tables
    )
    cols, rows = run_sql(union, args.profile)
    summary["layer_counts"] = _rows(cols, rows)
    for name, sql in QUERIES.items():
        try:
            cols, rows = run_sql(sql, args.profile)
            summary[name] = _rows(cols, rows)
        except Exception as exc:  # one failing check must not lose the others
            summary[name] = {"error": str(exc)[:300]}
    for name, value in summary.items():
        if name != "exported_at_utc":
            (OUT / f"{name}.json").write_text(json.dumps(value, indent=1, default=str) + "\n")
    (OUT / "summary.json").write_text(json.dumps(summary, indent=1, default=str) + "\n")
    print(json.dumps(summary, indent=1, default=str)[:4000])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
