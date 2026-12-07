"""Delete live alerts that Gold has cleared but Snowflake still holds (one-off repair).

    python tools/clear_stale_alerts.py            # report only
    python tools/clear_stale_alerts.py --apply    # delete them (GRIDWATCH_LOADER connection)

Why: until Dec 7 2026 the warehouse deleted cleared alerts only between the earliest and the
latest alert hour of the newest export. An alert that a revision cleared before the earliest
alert still standing in the 48 h window stayed in DW.FACT_LIVE_ALERT (found by
tools/check_numbers.py: 'ba|AZPS|2026-11-25 16:00:00'). The live_alerts manifest now carries the
window start and OPS.MERGE_LIVE_ALERTS deletes over the whole window; this tool removes what the
old rule left behind.

Only final hours are compared: hours below the lowest alert hour of the newest merged
live_alerts run (the same cutoff tools/check_numbers.py uses), which no later run recomputes.
Keys only in Gold are reported, never inserted: the next export ships them. Idempotent.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
sys.path.insert(0, str(ROOT / "models" / "snowflake"))

from check_numbers import ALERT_KEYS, GOLD_ALERTS, SF_ALERT_CUTOFF, run_gold  # noqa: E402

SF_KEYS = "SELECT ENTITY_TYPE, ENTITY, HOUR_START_UTC FROM GRIDWATCH.DW.FACT_LIVE_ALERT"
DELETE = """DELETE FROM GRIDWATCH.DW.FACT_LIVE_ALERT
WHERE ENTITY_TYPE = %s AND ENTITY = %s AND HOUR_START_UTC = %s AND HOUR_START_UTC < %s"""


def stale_keys(sf: pd.DataFrame, gold: pd.DataFrame, cutoff) -> tuple[list[tuple], list[tuple]]:
    """(keys only in Snowflake, keys only in Gold) among hours below `cutoff`."""

    def keys(df: pd.DataFrame) -> set[tuple]:
        df = df[pd.to_datetime(df["HOUR_START_UTC"]) < pd.Timestamp(cutoff)]
        return {
            (str(t), str(e), pd.Timestamp(h).to_pydatetime())
            for t, e, h in df[ALERT_KEYS].itertuples(index=False)
        }

    s, g = keys(sf), keys(gold)
    return sorted(s - g), sorted(g - s)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Delete alerts Gold cleared but Snowflake kept.")
    p.add_argument("--connection", default="gridwatch", help="~/.snowflake connection (loader)")
    p.add_argument("--profile", default="a7", help="Databricks CLI profile")
    p.add_argument("--apply", action="store_true", help="delete (default: report only)")
    args = p.parse_args(argv)

    from connect import connect

    conn = connect(args.connection)
    try:
        cur = conn.cursor()
        cur.execute(SF_ALERT_CUTOFF)
        run_id, cutoff = cur.fetchone()
        cur.execute(SF_KEYS)
        sf = pd.DataFrame(cur.fetchall(), columns=ALERT_KEYS)
        gold = run_gold(GOLD_ALERTS, args.profile)
        only_sf, only_gold = stale_keys(sf, gold, cutoff)
        print(f"cutoff {cutoff} (run {run_id}); Snowflake {len(sf)} alerts, Gold {len(gold)}")
        print(f"only in Snowflake (stale): {len(only_sf)}")
        for k in only_sf:
            print(f"  {k[0]}|{k[1]}|{k[2]:%Y-%m-%d %H:%M:%S}")
        print(f"only in Gold (the next export ships them): {len(only_gold)}")
        if args.apply and only_sf:
            cur.execute("BEGIN")
            deleted = 0
            for t, e, h in only_sf:
                cur.execute(DELETE, (t, e, h, cutoff))
                deleted += cur.rowcount or 0
            cur.execute("COMMIT")
            print(f"deleted {deleted} stale alert(s)")
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
