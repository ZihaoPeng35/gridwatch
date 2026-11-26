"""Export warehouse evidence from Snowflake into docs/evidence/warehouse/ (run before teardown).

    python tools/export_warehouse_evidence.py                 # role GRIDWATCH_RO
    python tools/export_warehouse_evidence.py --only q1_ba_ranking,q4_alerts

Writes:
- queries/{name}.csv   the result of every registered app query (app/queries.py) with its
                       default binds: the numbers behind each Streamlit page and MCP tool, so
                       they survive the teardown of the warehouse
- tables.json          rows per DW / OPS table, with the newest load time per fact
- loads.json           LOAD_LOG per table and status: loads, rows merged, first and last load
- summary.json         per query: rows, columns, seconds; the generated time and the role

Read-only. Query outputs are aggregates, never raw NYISO files.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs" / "evidence" / "warehouse"
# Facts carry LOADED_AT; dims and ops tables are counted only.
LOADED_AT_TABLES = {
    "DW.FACT_BA_HOUR", "DW.FACT_NYISO_ZONE_HOUR", "DW.FACT_NODE_PRICE_HOUR",
    "DW.FACT_LIVE_ALERT", "DW.FACT_STREAM_BATCH",
}  # fmt: skip
LOADS_SQL = """
SELECT TABLE_NAME, STATUS, COUNT(*) AS N_LOADS, COUNT(DISTINCT RUN_ID) AS N_RUNS,
       SUM(ROWS_LOADED) AS ROWS_LOADED, SUM(ROWS_MERGED) AS ROWS_MERGED,
       MIN(LOADED_AT) AS FIRST_LOAD, MAX(LOADED_AT) AS LAST_LOAD
FROM GRIDWATCH.OPS.LOAD_LOG
GROUP BY TABLE_NAME, STATUS
ORDER BY TABLE_NAME, STATUS
"""


def _rows(cur) -> tuple[list[str], list[tuple]]:
    return [d[0].upper() for d in cur.description], cur.fetchall()


def _jsonable(v):
    return v.isoformat(sep=" ") if isinstance(v, datetime) else v


def export_queries(cur, names: list[str], out_dir: Path) -> list[dict]:
    import queries

    out_dir.mkdir(parents=True, exist_ok=True)
    summary = []
    for name in names:
        params = queries.params_for(name)
        t0 = time.monotonic()
        try:
            cur.execute(queries.to_pyformat(queries.sql_text(name)), params)
            cols, rows = _rows(cur)
        except Exception as e:  # keep exporting the rest; the summary records the failure
            summary.append({"query": name, "error": str(e)[:300]})
            print(f"FAIL  {name}: {str(e)[:120]}")
            continue
        secs = round(time.monotonic() - t0, 2)
        with (out_dir / f"{name}.csv").open("w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(cols)
            w.writerows([[_jsonable(v) for v in r] for r in rows])
        summary.append(
            {
                "query": name,
                "title": queries.QUERIES[name].title,
                "params": {k: _jsonable(v) for k, v in params.items()},
                "rows": len(rows),
                "columns": len(cols),
                "seconds": secs,
            }
        )
        print(f"ok    {name:24} {len(rows):>6} rows  {secs:>6.2f} s")
    return summary


def table_counts(cur) -> dict:
    from dw_schema import TABLES

    counts = {}
    for t in TABLES:
        name = t if isinstance(t, str) else t.name
        sql = f"SELECT COUNT(*){', MAX(LOADED_AT)' if name in LOADED_AT_TABLES else ''} "
        cur.execute(sql + f"FROM GRIDWATCH.{name}")
        row = cur.fetchone()
        counts[name] = {"rows": row[0]} | (
            {"last_loaded_at": _jsonable(row[1])} if len(row) > 1 else {}
        )
    return counts


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Export Snowflake query outputs and table counts.")
    p.add_argument("--connection", default="gridwatch_ro", help="~/.snowflake connection name")
    p.add_argument("--only", help="comma-separated query names")
    p.add_argument("--out-dir", default=str(OUT))
    args = p.parse_args(argv)

    sys.path.insert(0, str(ROOT / "app"))
    sys.path.insert(0, str(ROOT / "models" / "snowflake"))
    import queries
    from connect import connect

    names = args.only.split(",") if args.only else list(queries.QUERIES)
    out = Path(args.out_dir)
    conn = connect(args.connection)
    try:
        cur = conn.cursor()
        cur.execute("SELECT CURRENT_ROLE(), CURRENT_WAREHOUSE()")
        role, warehouse = cur.fetchone()
        summary = export_queries(cur, names, out / "queries")
        tables = table_counts(cur) if not args.only else None
        cur.execute(LOADS_SQL)
        cols, rows = _rows(cur)
        loads = [dict(zip(cols, map(_jsonable, r), strict=True)) for r in rows]
    finally:
        conn.close()

    now = datetime.now(UTC).isoformat(timespec="seconds")
    if tables is not None:
        (out / "tables.json").write_text(json.dumps(tables, indent=2) + "\n", encoding="utf-8")
    (out / "loads.json").write_text(json.dumps(loads, indent=2, default=str) + "\n", "utf-8")
    meta = {"generated_utc": now, "role": role, "warehouse": warehouse, "queries": summary}
    (out / "summary.json").write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    failed = [s for s in summary if "error" in s]
    print(f"\n{len(summary) - len(failed)}/{len(summary)} queries exported to {out}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
