"""NYISO poller: one run = fetch every configured dataset for the relevant ET dates,
land what changed, and print one JSON metrics line per (dataset, date).

Designed to run as a Cloud Run job every ~5 minutes, but works the same locally:

    python -m ingest.nyiso_poller --sink local:data/landing
    python -m ingest.nyiso_poller --sink gcs:<bucket> --publish projects/<p>/topics/<t>

Defaults can come from env vars (Cloud Run): GRIDWATCH_SINK, GRIDWATCH_TOPIC,
GRIDWATCH_DATASETS.

Event stream: after a file version is fully landed, one small JSON event goes to
Pub/Sub. A `_published/...` marker makes this at-least-once without re-sending on
every run; consumers dedupe on `digest`.

Failure isolation: one dataset failing does not stop the others; the process exits
non-zero at the end so the scheduler/job shows the failure and alerting can fire.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import date, datetime

import requests

from ingest import landing, nyiso
from ingest.httpfetch import FetchError, fetch
from ingest.timeutil import dates_to_poll, iso_z, utc_now

log = logging.getLogger("gridwatch.nyiso")

DEFAULT_DATASETS = ("pal", "realtime_zone", "damlbmp_zone", "isolf")
SOURCE = "nyiso"
FAILED = ("error", "header_drift", "publish_error")
# Stop fetching this many seconds after the start: the Cloud Run task timeout is 240 s
# (tools/gcp/03_deploy.ps1). A normal execution takes about 90 s, start-up included.
DEADLINE_S = 200.0


@dataclass
class DatasetRun:
    dataset: str
    file_date: str
    status: str  # landed|unchanged|not_modified|not_published|header_drift|publish_error|error
    url: str
    attempts: int = 0
    bytes: int = 0
    digest: str | None = None
    raw_written: bool = False
    normalized_written: bool = False
    records: int = 0
    lookahead_records: int = 0
    duplicate_keys: int = 0
    bad_rows: int = 0
    max_actual_ts_utc: str | None = None
    lag_seconds: float | None = None  # wall clock minus newest non-look-ahead interval
    published: bool = False
    error: str | None = None


def poll_one(
    ds: nyiso.Dataset,
    file_date: date,
    *,
    sink: landing.Sink,
    session: requests.Session,
    now: datetime,
    deadline: float | None = None,
) -> DatasetRun:
    url = nyiso.build_url(ds, file_date)
    run = DatasetRun(ds.name, file_date.isoformat(), "error", url)

    state_key = landing.state_path(SOURCE, ds.name, file_date)
    state_raw = sink.read(state_key)
    state = json.loads(state_raw) if state_raw else {}

    try:
        res = fetch(
            url, session=session, if_modified_since=state.get("last_modified"), deadline=deadline
        )
    except FetchError as exc:
        run.error = str(exc)
        return run
    run.attempts = res.attempts
    if res.status == "not_found":
        run.status = "not_published"  # normal for tomorrow's / today's not-yet-posted file
        return run
    if res.status == "not_modified":
        run.status = "not_modified"
        return run

    raw = res.content or b""
    run.bytes = len(raw)
    run.digest = landing.content_digest(raw)
    source_file = url.rsplit("/", 1)[-1]

    # Land the raw bytes first: even if parsing fails we keep the evidence.
    raw_key = landing.raw_path(SOURCE, ds.name, file_date, run.digest)
    run.raw_written = sink.put_if_absent(raw_key, landing.gzip_deterministic(raw))

    try:
        records, report = nyiso.parse(ds, raw, source_file=source_file, fetched_at=now)
    except nyiso.HeaderDriftError as exc:
        run.status = "header_drift"
        run.error = str(exc)
        return run  # state not advanced: the next run re-fetches and retries the parse

    run.records = report.records_out
    run.lookahead_records = report.lookahead_records
    run.duplicate_keys = report.duplicate_keys
    run.bad_rows = report.bad_rows
    run.max_actual_ts_utc = report.max_actual_ts_utc
    if report.max_actual_ts_utc:
        newest = datetime.fromisoformat(report.max_actual_ts_utc.replace("Z", "+00:00"))
        run.lag_seconds = round((now - newest).total_seconds(), 1)
    if report.errors:
        log.warning("%s %s parse problems: %s", ds.name, file_date, report.errors)

    norm_key = landing.normalized_path(SOURCE, ds.name, file_date, run.digest)
    run.normalized_written = sink.put_if_absent(
        norm_key, landing.gzip_deterministic(landing.to_jsonl(records))
    )
    run.status = "landed" if (run.raw_written or run.normalized_written) else "unchanged"

    # Advance state only after both artifacts are safely landed.
    sink.put(
        state_key,
        json.dumps(
            {"last_modified": res.last_modified, "digest": run.digest, "checked_at": iso_z(now)}
        ).encode(),
    )
    return run


Publish = Callable[[dict], object]


def landed_event(run: DatasetRun, sink: landing.Sink, now: datetime) -> dict:
    d = date.fromisoformat(run.file_date)
    uri = getattr(sink, "uri", lambda path: path)
    return {
        "event": "file_landed",
        "source": SOURCE,
        "dataset": run.dataset,
        "file_date": run.file_date,
        "digest": run.digest,
        "raw_uri": uri(landing.raw_path(SOURCE, run.dataset, d, run.digest)),
        "normalized_uri": uri(landing.normalized_path(SOURCE, run.dataset, d, run.digest)),
        "records": run.records,
        "lookahead_records": run.lookahead_records,
        "max_actual_ts_utc": run.max_actual_ts_utc,
        "lag_seconds": run.lag_seconds,
        "published_at_utc": iso_z(now),
    }


def publish_if_needed(run: DatasetRun, sink: landing.Sink, publish: Publish, now: datetime) -> None:
    if not run.digest or run.status not in ("landed", "unchanged"):
        return
    marker = landing.published_path(
        SOURCE, run.dataset, date.fromisoformat(run.file_date), run.digest
    )
    if sink.exists(marker):
        return
    publish(landed_event(run, sink, now))
    sink.put(marker, b"")
    run.published = True


def run_once(
    dataset_names: list[str],
    *,
    sink: landing.Sink,
    session: requests.Session | None = None,
    now: datetime | None = None,
    publish: Publish | None = None,
    deadline_s: float | None = DEADLINE_S,
) -> list[DatasetRun]:
    """Poll every dataset x date. With `deadline_s`, fetches stop retrying (and later files
    fail fast) that many seconds after the start, so the run ends and logs its results
    before the Cloud Run task timeout kills it."""
    session = session or requests.Session()
    now = now or utc_now()
    deadline = None if deadline_s is None else time.monotonic() + deadline_s
    results = []
    for name in dataset_names:
        ds = nyiso.DATASETS[name]
        for file_date in dates_to_poll(now, days_ahead=ds.days_ahead):
            try:
                run = poll_one(
                    ds, file_date, sink=sink, session=session, now=now, deadline=deadline
                )
            except Exception as exc:  # isolate: one bad dataset must not stop the rest
                log.exception("unexpected failure for %s %s", name, file_date)
                url = nyiso.build_url(ds, file_date)
                results.append(
                    DatasetRun(name, file_date.isoformat(), "error", url, error=repr(exc))
                )
                continue
            results.append(run)
            if publish is not None:
                try:
                    publish_if_needed(run, sink, publish, now)
                except Exception as exc:  # landed but not announced: retried next run
                    log.exception("publish failed for %s %s", name, file_date)
                    run.status, run.error = "publish_error", repr(exc)
    return results


def make_sink(spec: str) -> landing.Sink:
    kind, _, target = spec.partition(":")
    if kind == "local":
        return landing.LocalSink(target or "data/landing")
    if kind == "gcs" and target:
        from ingest.gcp import GcsSink

        bucket, _, prefix = target.partition("/")
        return GcsSink(bucket, prefix=prefix)
    raise SystemExit(f"unsupported sink {spec!r} (use local:<dir> or gcs:<bucket>[/prefix])")


def make_publisher(topic: str | None) -> Publish | None:
    if not topic:
        return None
    from ingest.gcp import PubSubPublisher

    pub = PubSubPublisher(topic)
    return lambda event: pub.publish(event, source=event["source"], dataset=event["dataset"])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    env = os.environ.get
    parser.add_argument("--datasets", default=env("GRIDWATCH_DATASETS", ",".join(DEFAULT_DATASETS)))
    parser.add_argument("--sink", default=env("GRIDWATCH_SINK", "local:data/landing"))
    parser.add_argument("--publish", default=env("GRIDWATCH_TOPIC"), help="Pub/Sub topic path")
    parser.add_argument(
        "--deadline-seconds", type=float, default=float(env("NYISO_DEADLINE_SECONDS", DEADLINE_S))
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")

    names = [n.strip() for n in args.datasets.split(",") if n.strip()]
    unknown = sorted(set(names) - set(nyiso.DATASETS))
    if unknown:
        parser.error(f"unknown datasets {unknown}; known: {sorted(nyiso.DATASETS)}")

    results = run_once(
        names,
        sink=make_sink(args.sink),
        publish=make_publisher(args.publish),
        deadline_s=args.deadline_seconds,
    )
    for r in results:
        # One JSON object per line: Cloud Logging parses these as structured logs
        # (jsonPayload), and `severity` sets the log level shown in the console.
        severity = "ERROR" if r.status in FAILED else "INFO"
        print(json.dumps({"severity": severity, "event": "nyiso_poll", **asdict(r)}), flush=True)
    failed = [r for r in results if r.status in FAILED]
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
