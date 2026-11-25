"""Download the history EDA profile from the Volume into docs/evidence/eda/.

    python tools/eda_to_evidence.py                 # newest run under exports/eda/
    python tools/eda_to_evidence.py --run-id 20261125T200000Z --profile a7

The batch job's `eda` step writes exports/eda/{run_id}/eda.json (+ CSVs) to the landing
Volume. This copies that run's files here (Databricks Files API) so the evidence survives
teardown. Auth: a short-lived OAuth token from the Databricks CLI profile, used in-process
only and never printed or written anywhere.
"""

from __future__ import annotations

import argparse
import configparser
import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from ingest.databricks_files import FilesApi  # noqa: E402
from lake import contracts as c  # noqa: E402

OUT = ROOT / "docs" / "evidence" / "eda"


def _api(profile: str) -> FilesApi:
    host = os.environ.get("DATABRICKS_HOST")
    if not host:
        cfg = configparser.ConfigParser()
        cfg.read(os.path.expanduser("~/.databrickscfg"))
        host = cfg[profile]["host"]  # FilesApi keeps scheme + host only
    out = subprocess.run(
        ["databricks", "auth", "token", "-p", profile], capture_output=True, text=True, check=True
    )
    return FilesApi(host, json.loads(out.stdout)["access_token"])


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--profile", default="a7")
    p.add_argument("--catalog", default=c.CATALOG)
    p.add_argument("--prefix", default=c.SCHEMA_PREFIX)
    p.add_argument("--run-id", default="")
    p.add_argument("--out", default=str(OUT))
    args = p.parse_args(argv)

    api = _api(args.profile)
    base = f"{c.volume_root(args.catalog, args.prefix)}/exports/eda"
    runs = sorted(
        e["path"].rstrip("/").rsplit("/", 1)[-1]
        for e in api.list_dir(base)
        if e.get("is_directory")
    )
    if not runs:
        print(f"no EDA runs under {base}", file=sys.stderr)
        return 1
    run_id = args.run_id or runs[-1]
    if run_id not in runs:
        print(f"run {run_id} not found; have {runs[-5:]}", file=sys.stderr)
        return 1
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    files = []
    for path in api.walk(f"{base}/{run_id}"):
        name = path.rsplit("/", 1)[-1]
        data = api.download(path)
        if data is None:
            continue
        (out / name).write_bytes(data)
        files.append(name)
    doc = json.loads((out / "eda.json").read_text(encoding="utf-8"))
    print(json.dumps({"run_id": run_id, "files": sorted(files), "out": str(out),
                      "highlights": doc.get("highlights"), "errors": doc.get("errors")},
                     indent=1, default=str))  # fmt: skip
    return 0


if __name__ == "__main__":
    sys.exit(main())
