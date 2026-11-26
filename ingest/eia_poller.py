"""EIA-930 poller: one run = page through the last N hours of D and DF for every BA,
land one raw + one normalized artifact (content-hash named), publish one event.

    EIA_API_KEY=... python -m ingest.eia_poller --sink local:data/landing

Cloud Run: the key comes from Secret Manager as env var EIA_API_KEY; it is never logged
(display URLs are redacted) and is scrubbed from the raw body before landing.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from dataclasses import asdict, dataclass
from datetime import datetime

import requests

from ingest import eia, landing
from ingest.httpfetch import FetchError, fetch
from ingest.nyiso_poller import make_publisher, make_sink
from ingest.timeutil import iso_z, utc_now

log = logging.getLogger("gridwatch.eia")
SOURCE, DATASET = "eia", "region_data"
MAX_PAGES = 20
# Stop fetching this many seconds after the start: the Cloud Run task timeout is 300 s
# (tools/gcp/04_deploy_eia.ps1) and landing + publishing need a few seconds after the last page.
DEADLINE_S = 240.0


@dataclass
class EiaRun:
    status: str  # landed | unchanged | schema_drift | publish_error | error
    window_start: str
    window_end: str
    pages: int = 0
    total_reported: int = 0
    records: int = 0
    respondents: int = 0
    null_values: int = 0
    bad_rows: int = 0
    future_records: int = 0
    max_demand_period_utc: str | None = None  # newest hour with an actual demand value
    lag_seconds: float | None = None
    digest: str | None = None
    raw_written: bool = False
    normalized_written: bool = False
    published: bool = False
    error: str | None = None


def run_once(
    *,
    api_key: str,
    sink: landing.Sink,
    lookback_hours: int = 48,
    session: requests.Session | None = None,
    now: datetime | None = None,
    publish=None,
    deadline_s: float | None = DEADLINE_S,
    clock=time.monotonic,
    sleep=time.sleep,
) -> EiaRun:
    session = session or requests.Session()
    now = now or utc_now()
    deadline = None if deadline_s is None else clock() + deadline_s
    start, end = eia.window(now, lookback_hours)
    run = EiaRun("error", start, end)

    pages_raw: list[bytes] = []
    records: list[dict] = []
    offset = 0
    try:
        while run.pages < MAX_PAGES:
            url, shown = eia.build_url(api_key=api_key, start=start, end=end, offset=offset)
            res = fetch(
                url, session=session, display_url=shown, deadline=deadline, clock=clock,
                sleep=sleep,
            )  # fmt: skip
            if res.status != "ok" or res.content is None:
                raise FetchError(f"{shown} -> {res.status}")
            body = res.content.replace(api_key.encode(), b"REDACTED")  # never land the key
            page, rep = eia.parse_page(body, fetched_at=now, offset=offset)
            pages_raw.append(body)
            records.extend(page)
            run.pages += 1
            run.total_reported = rep.total
            run.null_values += rep.null_values
            run.bad_rows += rep.bad_rows
            if rep.errors:
                log.warning("EIA parse problems: %s", rep.errors)
            offset += rep.rows
            if rep.rows == 0 or offset >= rep.total:
                break
    except eia.SchemaDriftError as exc:
        run.status, run.error = "schema_drift", str(exc)
        return run
    except FetchError as exc:
        run.error = str(exc)
        return run

    run.records = len(records)
    run.respondents = len({r["entity"] for r in records})
    run.future_records = sum(r["is_future"] for r in records)
    demand = [r["period_utc"] for r in records if r["type"] == "D" and r["value_mwh"] is not None]
    if demand:
        run.max_demand_period_utc = max(demand)
        newest = datetime.fromisoformat(run.max_demand_period_utc.replace("Z", "+00:00"))
        run.lag_seconds = round((now - newest).total_seconds(), 1)

    # Raw = the page bodies as served (key scrubbed), one per line. The digest covers only
    # the data, so an hour with no new or revised values lands nothing new.
    raw = b"\n".join(pages_raw) + b"\n"
    stable = json.dumps(
        [{k: r[k] for k in ("entity", "type", "period", "value_mwh")} for r in records],
        separators=(",", ":"),
    ).encode()
    run.digest = landing.content_digest(stable)
    file_date = now.date()
    run.raw_written = sink.put_if_absent(
        landing.raw_path(SOURCE, DATASET, file_date, run.digest).replace(".csv.gz", ".jsonl.gz"),
        landing.gzip_deterministic(raw),
    )
    run.normalized_written = sink.put_if_absent(
        landing.normalized_path(SOURCE, DATASET, file_date, run.digest),
        landing.gzip_deterministic(landing.to_jsonl(records)),
    )
    run.status = "landed" if (run.raw_written or run.normalized_written) else "unchanged"

    if publish is not None:
        marker = landing.published_path(SOURCE, DATASET, file_date, run.digest)
        if not sink.exists(marker):
            try:
                publish(
                    {
                        "event": "batch_landed",
                        "source": SOURCE,
                        "dataset": DATASET,
                        "digest": run.digest,
                        "normalized_uri": getattr(sink, "uri", lambda path: path)(
                            landing.normalized_path(SOURCE, DATASET, file_date, run.digest)
                        ),
                        "window_start": start,
                        "window_end": end,
                        "records": run.records,
                        "respondents": run.respondents,
                        "max_demand_period_utc": run.max_demand_period_utc,
                        "lag_seconds": run.lag_seconds,
                        "published_at_utc": iso_z(now),
                    }
                )
                sink.put(marker, b"")
                run.published = True
            except Exception as exc:
                log.exception("publish failed")
                run.status, run.error = "publish_error", repr(exc)
    return run


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    env = os.environ.get
    parser.add_argument("--sink", default=env("GRIDWATCH_SINK", "local:data/landing"))
    parser.add_argument("--publish", default=env("GRIDWATCH_EIA_TOPIC"), help="Pub/Sub topic path")
    parser.add_argument("--lookback-hours", type=int, default=int(env("EIA_LOOKBACK_HOURS", "48")))
    parser.add_argument(
        "--deadline-seconds", type=float, default=float(env("EIA_DEADLINE_SECONDS", DEADLINE_S))
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")

    api_key = (env("EIA_API_KEY") or "").strip()  # strip: secrets often carry a newline
    if not api_key:
        print(
            json.dumps({"severity": "ERROR", "event": "eia_poll", "error": "EIA_API_KEY not set"})
        )
        return 2
    publisher = make_publisher(args.publish)
    run = run_once(
        api_key=api_key,
        sink=make_sink(args.sink),
        lookback_hours=args.lookback_hours,
        deadline_s=args.deadline_seconds,
        publish=(lambda e: publisher(e)) if publisher else None,
    )
    severity = "INFO" if run.status in ("landed", "unchanged") else "ERROR"
    print(json.dumps({"severity": severity, "event": "eia_poll", **asdict(run)}), flush=True)
    return 0 if severity == "INFO" else 1


if __name__ == "__main__":
    sys.exit(main())
