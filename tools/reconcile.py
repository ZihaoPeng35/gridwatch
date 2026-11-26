"""Prove the numbers: reconcile Databricks export manifests against Snowflake STAGE and DW.

    python tools/reconcile.py                       # latest run of every Gold table
    python tools/reconcile.py --run-id 20261201T1200Z --run-id 20261201T1300Z
    python tools/reconcile.py --connection gridwatch --no-write

For each run it calls GRIDWATCH.OPS.RECONCILE(run_id) (models/snowflake/90_reconcile.sql), which
writes PASS/FAIL rows to OPS.RECONCILIATION; global integrity checks run once, with the last run.
The checks are printed and saved to docs/evidence/reconciliation/reconciliation_{UTC date}.json
and .csv. Exit code 1 if any check failed.

Connection: --connection, else env SNOWFLAKE_CONNECTION (default "gridwatch") from
~/.snowflake/, else SNOWFLAKE_* env vars with key-pair auth (see models/snowflake/connect.py).
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = ROOT / "docs" / "evidence" / "reconciliation"
COLUMNS = (
    "CHECK_NAME",
    "TABLE_NAME",
    "RUN_ID",
    "SOURCE_VALUE",
    "WAREHOUSE_VALUE",
    "DIFF",
    "PASSED",
    "DETAIL",
    "CHECKED_AT",
    "CHECK_ID",
)
GLOBAL_RUN = "global"  # run_id used when no export manifest exists yet

# The newest run per table whose files have been merged. A manifest can land a few minutes
# before its data files (volume-sync copies them in turn, the hourly load may run in between);
# such a run is "pending", not failed, and is listed separately.
LATEST_RUNS_SQL = """
SELECT m.TABLE_NAME, m.RUN_ID
FROM GRIDWATCH.OPS.EXPORT_MANIFEST m
WHERE EXISTS (SELECT 1 FROM GRIDWATCH.OPS.LOAD_LOG l
              WHERE l.TABLE_NAME = m.TABLE_NAME AND l.RUN_ID = m.RUN_ID AND l.STATUS = 'MERGED')
QUALIFY ROW_NUMBER() OVER (PARTITION BY m.TABLE_NAME ORDER BY m.LOADED_AT DESC, m.RUN_ID DESC) = 1
ORDER BY m.TABLE_NAME
"""
PENDING_RUNS_SQL = """
SELECT m.TABLE_NAME, m.RUN_ID, m.LOADED_AT
FROM GRIDWATCH.OPS.EXPORT_MANIFEST m
WHERE NOT EXISTS (SELECT 1 FROM GRIDWATCH.OPS.LOAD_LOG l
                  WHERE l.TABLE_NAME = m.TABLE_NAME AND l.RUN_ID = m.RUN_ID AND l.STATUS = 'MERGED')
ORDER BY m.LOADED_AT DESC
LIMIT 20
"""
CHECKS_SQL = f"""
SELECT {", ".join(COLUMNS)}
FROM GRIDWATCH.OPS.RECONCILIATION
WHERE CHECK_ID = %s
ORDER BY TABLE_NAME, CHECK_NAME
"""


def plan_runs(latest: list[tuple[str, str]], explicit: list[str] | None) -> list[str]:
    """Distinct run ids to reconcile, in a stable order."""
    if explicit:
        return list(dict.fromkeys(explicit))
    runs = list(dict.fromkeys(run for _table, run in latest))
    return runs or [GLOBAL_RUN]


def to_record(row) -> dict:
    rec = dict(zip(COLUMNS, row, strict=True))
    for k, v in rec.items():
        if isinstance(v, datetime):
            rec[k] = v.isoformat(sep=" ")
    rec["PASSED"] = bool(rec["PASSED"])
    return rec


def format_table(records: list[dict]) -> str:
    cols = ("RESULT", "CHECK_NAME", "RUN_ID", "SOURCE_VALUE", "WAREHOUSE_VALUE", "DIFF")
    rows = [
        (
            "PASS" if r["PASSED"] else "FAIL",
            str(r["CHECK_NAME"]),
            str(r["RUN_ID"] or ""),
            _short(r["SOURCE_VALUE"]),
            _short(r["WAREHOUSE_VALUE"]),
            "" if r["DIFF"] is None else f"{float(r['DIFF']):.6g}",
        )
        for r in records
    ]
    widths = [
        max(len(c), *(len(row[i]) for row in rows)) if rows else len(c) for i, c in enumerate(cols)
    ]
    line = "  ".join(c.ljust(w) for c, w in zip(cols, widths, strict=True))
    out = [line, "-" * len(line)]
    out += ["  ".join(v.ljust(w) for v, w in zip(row, widths, strict=True)) for row in rows]
    failed = sum(not r["PASSED"] for r in records)
    out.append(f"\n{len(records)} checks, {len(records) - failed} passed, {failed} failed")
    return "\n".join(out)


def _short(value, width: int = 28) -> str:
    s = "" if value is None else str(value)
    return s if len(s) <= width else s[: width - 1] + "~"


def write_evidence(records: list[dict], out_dir: Path, when: datetime) -> tuple[Path, Path]:
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = f"reconciliation_{when:%Y%m%d}"
    summary = {
        "generated_utc": when.isoformat(timespec="seconds"),
        "checks": len(records),
        "failed": sum(not r["PASSED"] for r in records),
        "runs": sorted({str(r["RUN_ID"]) for r in records}),
        "results": records,
    }
    json_path, csv_path = out_dir / f"{stem}.json", out_dir / f"{stem}.csv"
    json_path.write_text(json.dumps(summary, indent=2, default=str) + "\n", encoding="utf-8")
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(records)
    return json_path, csv_path


def run(conn, run_ids: list[str] | None, refresh: bool) -> list[dict]:
    cur = conn.cursor()
    if refresh:
        cur.execute("CALL GRIDWATCH.OPS.LOAD_MANIFESTS()")
    cur.execute(LATEST_RUNS_SQL)
    runs = plan_runs(cur.fetchall(), run_ids)
    records: list[dict] = []
    for i, run_id in enumerate(runs):
        include_global = i == len(runs) - 1
        cur.execute("CALL GRIDWATCH.OPS.RECONCILE(%s, %s)", (run_id, include_global))
        result = cur.fetchone()[0]
        result = json.loads(result) if isinstance(result, str) else result
        cur.execute(CHECKS_SQL, (result["check_id"],))
        records += [to_record(row) for row in cur.fetchall()]
    cur.execute(PENDING_RUNS_SQL)
    for table, run_id, loaded_at in cur.fetchall():
        print(f"pending (manifest in, data not merged yet): {table} {run_id} since {loaded_at}")
    return records


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Reconcile export manifests with Snowflake.")
    p.add_argument("--run-id", action="append", help="run(s) to check (default: latest per table)")
    p.add_argument("--connection", help="connection name in ~/.snowflake/")
    p.add_argument("--out-dir", default=str(OUT_DIR))
    p.add_argument("--no-write", action="store_true", help="print only")
    p.add_argument(
        "--refresh-manifests",
        action="store_true",
        help="CALL OPS.LOAD_MANIFESTS() first (uses the warehouse)",
    )
    args = p.parse_args(argv)

    sys.path.insert(0, str(ROOT / "models" / "snowflake"))
    from connect import connect

    conn = connect(args.connection)
    try:
        records = run(conn, args.run_id, args.refresh_manifests)
    finally:
        conn.close()
    print(format_table(records))
    if not args.no_write:
        paths = write_evidence(records, Path(args.out_dir), datetime.now(UTC))
        print("wrote " + ", ".join(str(x) for x in paths))
    return 1 if any(not r["PASSED"] for r in records) else 0


if __name__ == "__main__":
    sys.exit(main())
