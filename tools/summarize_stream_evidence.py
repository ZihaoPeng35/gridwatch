"""Summarize exported live-stream evidence (data/evidence_raw) into docs/evidence/.

    powershell -File tools/gcp/export_evidence.ps1   # in a terminal with gcloud credentials
    python tools/summarize_stream_evidence.py

Writes docs/evidence/week8/stream_summary.json and stream_runs.csv (per run x dataset).
"""

from __future__ import annotations

import csv
import json
import os
import re
import statistics
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "evidence_raw"
OUT = ROOT / "docs" / "evidence" / os.environ.get("GRIDWATCH_EVIDENCE_DIR", "week8")


def load_json(name: str):
    text = (RAW / name).read_text(encoding="utf-8-sig").strip()
    return json.loads(text) if text else []


def summarize_eia() -> dict:
    if not (RAW / "eia_logs.json").exists():
        return {}
    logs = [e.get("jsonPayload", {}) for e in load_json("eia_logs.json")]
    execs = load_json("eia_executions.json") if (RAW / "eia_executions.json").exists() else []
    ok = [p for p in logs if p.get("status") in ("landed", "unchanged")]
    lags = [p["lag_seconds"] for p in ok if p.get("lag_seconds")]
    return {
        "eia_executions": len(execs),
        "eia_executions_succeeded": sum(
            1 for e in execs if (e.get("status", {}).get("succeededCount") or 0) >= 1
        ),
        "eia_runs_ok": len(ok),
        "eia_status_counts": dict(Counter(p.get("status") for p in logs)),
        "eia_respondents_max": max((p.get("respondents") or 0 for p in ok), default=0),
        "eia_records_last": ok[0].get("records") if ok else None,
        "eia_pages_last": ok[0].get("pages") if ok else None,
        "eia_lag_seconds_median": round(statistics.median(lags), 1) if lags else None,
        "eia_events_published": sum(1 for p in logs if p.get("published")),
    }


def summarize_sync_and_backfill() -> dict:
    out: dict = {}
    if (RAW / "sync_logs.json").exists():
        runs = [e.get("jsonPayload", {}) for e in load_json("sync_logs.json")]
        keys = ("events_pulled", "events_acked", "copied_to_volume", "copied_to_gcs",
                "bytes_copied")  # fmt: skip
        out["volume_sync_runs"] = len(runs)
        out["volume_sync_runs_with_errors"] = sum(1 for r in runs if r.get("errors"))
        out.update({f"volume_sync_{k}": sum(r.get(k) or 0 for r in runs) for k in keys})
    if (RAW / "backfill_logs.json").exists():
        summaries = [e.get("jsonPayload", {}) for e in load_json("backfill_logs.json")]
        out["backfill_task_summaries"] = len(summaries)
        out["backfill_by_kind"] = dict(Counter(s.get("kind") for s in summaries))
        out["backfill_summaries"] = summaries[:50]
    return out


def main() -> None:
    logs = load_json("poll_logs.json")
    execs = load_json("executions.json")
    rows = []
    for entry in logs:
        p = entry.get("jsonPayload", {})
        rows.append(
            {
                "timestamp": entry.get("timestamp"),
                "execution": entry.get("labels", {}).get("run.googleapis.com/execution_name"),
                **{k: p.get(k) for k in (
                    "dataset", "file_date", "status", "attempts", "bytes", "records",
                    "lookahead_records", "duplicate_keys", "bad_rows", "max_actual_ts_utc",
                    "lag_seconds", "published",
                )},
            }
        )  # fmt: skip
    rows.sort(key=lambda r: r["timestamp"] or "")
    OUT.mkdir(parents=True, exist_ok=True)
    with open(OUT / "stream_runs.csv", "w", newline="") as f:
        if rows:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)

    status = Counter(r["status"] for r in rows)
    by_ds = defaultdict(Counter)
    for r in rows:
        by_ds[r["dataset"]][r["status"]] += 1
    pal_lags = [r["lag_seconds"] for r in rows if r["dataset"] == "pal" and r["lag_seconds"]]
    pal_landed = [r for r in rows if r["dataset"] == "pal" and r["status"] == "landed"]

    succeeded = [e for e in execs if (e.get("status", {}).get("succeededCount") or 0) >= 1]
    failed = [e for e in execs if (e.get("status", {}).get("failedCount") or 0) >= 1]
    starts = sorted(s for e in execs if (s := (e.get("status") or {}).get("startTime")))
    durations = []
    for e in execs:
        s = e.get("status", {})
        if s.get("startTime") and s.get("completionTime"):
            from datetime import datetime

            t0 = datetime.fromisoformat(s["startTime"].replace("Z", "+00:00"))
            t1 = datetime.fromisoformat(s["completionTime"].replace("Z", "+00:00"))
            durations.append((t1 - t0).total_seconds())

    objects = []
    obj_re = re.compile(r"^\s*(\d+)\s+(\S+)\s+(gs://\S+)$")
    objects_txt = RAW / "objects.txt"
    if objects_txt.exists():
        for line in objects_txt.read_text(encoding="utf-8-sig").splitlines():
            m = obj_re.match(line)
            if m:
                objects.append((int(m.group(1)), m.group(3)))
    raw_objs = [o for o in objects if "/bronze/raw/" in o[1]]
    norm_objs = [o for o in objects if "/bronze/normalized/" in o[1]]

    summary = {
        "executions": len(execs),
        "executions_succeeded": len(succeeded),
        "executions_failed": len(failed),
        "first_execution_utc": starts[0] if starts else None,
        "last_execution_utc": starts[-1] if starts else None,
        "execution_seconds_median": round(statistics.median(durations), 1) if durations else None,
        "poll_results": len(rows),
        "status_counts": dict(status),
        "status_by_dataset": {k: dict(v) for k, v in by_ds.items()},
        "events_published": sum(1 for r in rows if r["published"]),
        "pal_versions_landed": len(pal_landed),
        "pal_lag_seconds_median": round(statistics.median(pal_lags), 1) if pal_lags else None,
        "pal_lag_seconds_max": max(pal_lags) if pal_lags else None,
        "gcs_raw_objects": len(raw_objs),
        "gcs_normalized_objects": len(norm_objs),
        "gcs_bytes_total": sum(o[0] for o in objects),
    }
    summary.update(summarize_eia())
    summary.update(summarize_sync_and_backfill())
    summary["events_published_total"] = summary["events_published"] + summary.get(
        "eia_events_published", 0
    )
    (OUT / "stream_summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
