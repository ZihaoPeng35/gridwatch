"""Derive the NYISO price-node reference list from Silver and write the Cloud SQL seed CSV.

    python tools/build_price_nodes.py [--out data/reference/price_nodes.csv]
    powershell -File tools\\gcp\\12_load_reference.ps1 -SkipDdl
        -PriceNodes data\\reference\\price_nodes.csv

One row per (ptid, published name): a generator that NYISO renamed gets one SCD2 version per
name, valid from the first interval that name appeared (the first version of each ptid is
valid from 2000-01-01, the project-wide history start). Names and PTIDs are derived reference
data, not raw NYISO files; the CSV stays under data/ (gitignored) anyway.
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

from dbsql import run_sql

ROOT = Path(__file__).resolve().parents[1]
SQL = """
WITH v AS (
  SELECT ptid, name AS node_name, level, min(interval_end_utc) AS first_seen,
         max(interval_end_utc) AS last_seen, count(*) AS intervals
  FROM workspace.gridwatch_silver.nyiso_lbmp_5min
  WHERE ptid IS NOT NULL AND name IS NOT NULL
  GROUP BY ptid, name, level
), bounds AS (
  SELECT min(first_seen) AS data_start, max(last_seen) AS data_end FROM v WHERE level = 'gen'
), ranked AS (
  SELECT v.*, b.data_start, b.data_end,
         row_number() OVER (PARTITION BY ptid ORDER BY first_seen, node_name) AS version,
         count(*) OVER (PARTITION BY ptid) AS n_versions
  FROM v CROSS JOIN bounds b
)
SELECT ptid, node_name, level,
       -- in the data from its first week: assume it existed before (history start); else it
       -- was commissioned when it first appeared
       CASE WHEN version = 1 AND first_seen < data_start + INTERVAL 7 DAYS
            THEN '2000-01-01T00:00:00Z'
            ELSE date_format(first_seen, "yyyy-MM-dd'T'HH:mm:ss'Z'") END AS valid_from,
       -- last name of a ptid not published for 14 days: retired after its last interval
       CASE WHEN version = n_versions AND last_seen < data_end - INTERVAL 14 DAYS
            THEN date_format(last_seen + INTERVAL 5 MINUTES, "yyyy-MM-dd'T'HH:mm:ss'Z'")
            ELSE '' END AS valid_to,
       date_format(first_seen, "yyyy-MM-dd'T'HH:mm:ss'Z'") AS first_seen_utc,
       date_format(last_seen, "yyyy-MM-dd'T'HH:mm:ss'Z'") AS last_seen_utc, intervals, version
FROM ranked ORDER BY ptid, version
"""


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--out", type=Path, default=ROOT / "data" / "reference" / "price_nodes.csv")
    p.add_argument("--profile", default="a7")
    args = p.parse_args()
    cols, rows = run_sql(SQL, args.profile, timeout_s=900)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(cols)
        w.writerows(rows)
    ptids = {r[0] for r in rows}
    renamed = sum(1 for r in rows if str(r[cols.index("version")]) != "1")
    added = sum(1 for r in rows if not str(r[cols.index("valid_from")]).startswith("2000"))
    retired = sum(1 for r in rows if r[cols.index("valid_to")])
    print(f"commissioned after the data start: {added}; retired: {retired}")
    levels = {}
    for r in rows:
        levels[r[2]] = levels.get(r[2], 0) + 1
    print(f"wrote {args.out}: {len(rows)} versions, {len(ptids)} ptids, {renamed} renames")
    print(f"versions by level: {levels}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
