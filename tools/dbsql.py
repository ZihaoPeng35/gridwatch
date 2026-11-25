"""Run SQL on the Databricks SQL warehouse (Statement Execution API) and print the result.

    python tools/dbsql.py "SELECT count(*) FROM workspace.gridwatch_silver.eia_ba_hour"
    python tools/dbsql.py -f query.sql --json out.json

Auth: a short-lived OAuth token from the Databricks CLI profile, used in-process only.
Used for verification and evidence (row counts, spot checks); not part of the pipeline.
"""

from __future__ import annotations

import argparse
import configparser
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlparse

import requests


def _auth(profile: str) -> tuple[str, dict]:
    cfg = configparser.ConfigParser()
    cfg.read(os.path.expanduser("~/.databrickscfg"))
    host = cfg[profile]["host"]
    base = f"https://{urlparse(host if '://' in host else 'https://' + host).netloc}"
    out = subprocess.run(
        ["databricks", "auth", "token", "-p", profile], capture_output=True, text=True, check=True
    )
    return base, {"Authorization": f"Bearer {json.loads(out.stdout)['access_token']}"}


def warehouse_id(base: str, headers: dict) -> str:
    resp = requests.get(f"{base}/api/2.0/sql/warehouses", headers=headers, timeout=60)
    resp.raise_for_status()
    return resp.json()["warehouses"][0]["id"]


def run_sql(sql: str, profile: str = "a7", timeout_s: int = 600) -> tuple[list[str], list[list]]:
    base, headers = _auth(profile)
    body = {
        "statement": sql,
        "warehouse_id": warehouse_id(base, headers),
        "wait_timeout": "30s",
        "on_wait_timeout": "CONTINUE",
        "format": "JSON_ARRAY",
        "disposition": "INLINE",
    }
    resp = requests.post(f"{base}/api/2.0/sql/statements", headers=headers, json=body, timeout=90)
    resp.raise_for_status()
    st = resp.json()
    deadline = time.monotonic() + timeout_s
    while st["status"]["state"] in ("PENDING", "RUNNING"):
        if time.monotonic() > deadline:
            raise TimeoutError(sql[:80])
        time.sleep(3)
        st = requests.get(
            f"{base}/api/2.0/sql/statements/{st['statement_id']}", headers=headers, timeout=60
        ).json()
    if st["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(json.dumps(st["status"])[:800])
    cols = [c["name"] for c in st["manifest"]["schema"]["columns"]]
    return cols, st.get("result", {}).get("data_array", []) or []


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("sql", nargs="?")
    p.add_argument("-f", "--file")
    p.add_argument("--profile", default="a7")
    p.add_argument("--json", help="also write {columns, rows} to this file")
    args = p.parse_args()
    sql = Path(args.file).read_text(encoding="utf-8") if args.file else args.sql
    if not sql:
        p.error("give SQL or -f file")
    cols, rows = run_sql(sql, args.profile)
    widths = [max(len(str(x)) for x in [c, *(r[i] for r in rows)]) for i, c in enumerate(cols)]
    print("  ".join(c.ljust(w) for c, w in zip(cols, widths, strict=True)))
    for r in rows:
        print("  ".join(str(x).ljust(w) for x, w in zip(r, widths, strict=True)))
    if args.json:
        with open(args.json, "w", encoding="utf-8") as fh:
            json.dump({"sql": sql, "columns": cols, "rows": rows}, fh, indent=1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
