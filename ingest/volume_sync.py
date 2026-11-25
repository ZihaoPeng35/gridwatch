"""volume-sync: deliver landed files from GCS into the Databricks Volume (and Gold exports back).

    python -m ingest.volume_sync --gcs <bucket> --volume <volume root>
        --subscription projects/<p>/subscriptions/gridwatch-nyiso-volume-sync
        --reconcile live --export exports/

Three passes, each idempotent (create-only on the destination):
1. events     Pull "file landed" events from Pub/Sub, copy each `normalized_uri` into the
              Volume, then ack. A crash before the ack means redelivery, and the create-only
              upload turns the second copy into a no-op: at-least-once delivery, exactly-once
              effect. This is what makes Pub/Sub the event bus between GCP and Databricks.
2. reconcile  Safety net and history path: diff a GCS prefix against the same Volume
              prefix (directory listings, not one HEAD per file) and copy what is missing.
              Live prefixes are limited to the last `--days` date folders to keep listings
              small; history/reference prefixes are diffed in full.
3. export     The reverse direction: Gold Parquet exports written by Databricks into the
              Volume's `exports/` are copied to GCS, where Snowflake's stage reads them.

Only `bronze/normalized/`, `bronze/history/` and `reference/` go to the Volume; raw files stay
in GCS (docs/interfaces.md, "File areas").
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import threading
import time
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta

from ingest.timeutil import et_date, iso_z, utc_now

log = logging.getLogger("volume_sync")

DEFAULT_VOLUME_ROOT = "/Volumes/workspace/gridwatch_bronze/landing"
TO_VOLUME_PREFIXES = ("bronze/normalized/", "bronze/history/", "reference/")
DATED_ROOTS = {
    "bronze/normalized/nyiso/": ("pal", "realtime_zone", "realtime_gen", "damlbmp_zone", "isolf"),
    "bronze/normalized/eia/": ("region_data",),
    "bronze/normalized/weather/": ("forecast", "observation"),
}


@dataclass
class SyncReport:
    started_utc: str
    events_pulled: int = 0
    events_acked: int = 0
    events_skipped: int = 0
    copied_to_volume: int = 0
    already_in_volume: int = 0
    copied_to_gcs: int = 0
    already_in_gcs: int = 0
    bytes_copied: int = 0
    errors: list[str] = field(default_factory=list)
    seconds: float = 0.0

    def __post_init__(self) -> None:
        self._lock = threading.Lock()  # counters are bumped from worker threads

    def add(self, **counts: int) -> None:
        with self._lock:
            for k, v in counts.items():
                setattr(self, k, getattr(self, k) + v)

    def error(self, msg: str) -> None:
        log.error(msg)
        with self._lock:
            if len(self.errors) < 20:
                self.errors.append(msg)


def relative_from_uri(uri: str, bucket: str) -> str | None:
    head = f"gs://{bucket}/"
    return uri[len(head) :] if uri and uri.startswith(head) else None


def allowed_to_volume(path: str) -> bool:
    return path.startswith(TO_VOLUME_PREFIXES) and ".." not in path.split("/")


def copy_one(src, dst, path: str, report: SyncReport, direction: str) -> bool:
    """Copy one sink-relative path; True when the destination now has it."""
    data = src.read(path)
    if data is None:
        report.error(f"{direction}: source missing {path}")
        return False
    written = dst.put_if_absent(path, data)
    side = "volume" if direction == "to_volume" else "gcs"
    report.add(
        **{f"copied_to_{side}": int(written), f"already_in_{side}": int(not written)},
        bytes_copied=len(data) if written else 0,
    )
    return True


def copy_missing(
    src, dst, paths: Iterable[str], report: SyncReport, direction: str, workers: int = 8
) -> int:
    todo = list(paths)
    if not todo:
        return 0

    def work(p: str) -> bool:
        try:
            return copy_one(src, dst, p, report, direction)
        except Exception as exc:  # one bad file must not stop the rest
            report.error(f"{direction}: {p}: {exc!r}")
            return False

    with ThreadPoolExecutor(max_workers=workers) as pool:
        return sum(pool.map(work, todo))


def dated_prefixes(now: datetime, days: int) -> list[str]:
    """Live folders for the last `days` dates. NYISO names folders by ET date, EIA by UTC."""
    dates = set()
    for d in range(days):
        dates.add((now - timedelta(days=d)).date())
        dates.add(et_date(now - timedelta(days=d)))
    out = []
    for root, datasets in DATED_ROOTS.items():
        for ds in datasets:
            out += [f"{root}{ds}/{day:%Y-%m-%d}/" for day in sorted(dates)]
    return out


def reconcile(src, dst, prefixes: Iterable[str], report: SyncReport, workers: int = 8) -> None:
    for prefix in prefixes:
        if not allowed_to_volume(prefix):
            report.error(f"reconcile: prefix not allowed into the Volume: {prefix}")
            continue
        have = set(dst.list_paths(prefix))
        missing = [p for p in src.list_paths(prefix) if p not in have and allowed_to_volume(p)]
        report.add(already_in_volume=len(have))
        if missing:
            log.info("reconcile %s: %d missing", prefix, len(missing))
        copy_missing(src, dst, missing, report, "to_volume", workers)


def export_back(volume, gcs, prefix: str, report: SyncReport, workers: int = 8) -> None:
    have = set(gcs.list_paths(prefix))
    missing = [p for p in volume.list_paths(prefix) if p not in have]
    report.add(already_in_gcs=len(have))
    copy_missing(volume, gcs, missing, report, "to_gcs", workers)


Puller = Callable[[str, int], list[tuple[str, bytes]]]  # -> [(ack_id, data)]
Acker = Callable[[str, list[str]], None]


def drain_events(
    subscription: str,
    pull: Puller,
    ack: Acker,
    src,
    dst,
    bucket: str,
    report: SyncReport,
    *,
    max_messages: int = 1000,
    batch: int = 100,
) -> None:
    seen = 0
    while seen < max_messages:
        msgs = pull(subscription, batch)
        if not msgs:
            return
        seen += len(msgs)
        report.events_pulled += len(msgs)
        ack_ids = []
        for ack_id, data in msgs:
            try:
                event = json.loads(data)
            except ValueError:
                report.error(f"event: not JSON on {subscription}")
                ack_ids.append(ack_id)  # poison message: drop it, it can never succeed
                continue
            path = relative_from_uri(event.get("normalized_uri", ""), bucket)
            if path is None or not allowed_to_volume(path):
                report.events_skipped += 1  # e.g. EIA events from before normalized_uri
                ack_ids.append(ack_id)
                continue
            try:
                if copy_one(src, dst, path, report, "to_volume"):
                    ack_ids.append(ack_id)
            except Exception as exc:  # not acked -> redelivered after the ack deadline
                report.error(f"event: {path}: {exc!r}")
        if ack_ids:
            ack(subscription, ack_ids)
            report.events_acked += len(ack_ids)


def make_pubsub():  # pragma: no cover - thin wrapper over the client library
    from google.cloud import pubsub_v1

    client = pubsub_v1.SubscriberClient()

    def pull(sub: str, n: int) -> list[tuple[str, bytes]]:
        resp = client.pull(
            request={"subscription": sub, "max_messages": n, "return_immediately": True},
            timeout=30,
        )
        return [(m.ack_id, m.message.data) for m in resp.received_messages]

    def ack(sub: str, ids: list[str]) -> None:
        for i in range(0, len(ids), 500):
            client.acknowledge(request={"subscription": sub, "ack_ids": ids[i : i + 500]})

    return pull, ack


def run(args, *, gcs=None, volume=None, pubsub=None, now: datetime | None = None) -> SyncReport:
    now = now or utc_now()
    report = SyncReport(started_utc=iso_z(now))
    t0 = time.monotonic()
    if gcs is None:
        from ingest.gcp import GcsSink

        gcs = GcsSink(args.gcs)
    if volume is None:
        from ingest.databricks_files import FilesApi, VolumeSink

        api = FilesApi(
            os.environ.get("DATABRICKS_HOST", ""), os.environ.get("DATABRICKS_TOKEN", "")
        )
        volume = VolumeSink(api, args.volume)
    if args.subscription:
        pull, ack = pubsub or make_pubsub()
        for sub in args.subscription:
            drain_events(
                sub, pull, ack, gcs, volume, args.gcs, report, max_messages=args.max_events
            )
    # Listing GCS costs a Class A operation per page: reconcile only in the first
    # `reconcile_window` minutes of each hour (default: every run).
    if args.reconcile and now.minute < args.reconcile_window:
        prefixes = []
        for p in args.reconcile:
            prefixes += dated_prefixes(now, args.days) if p == "live" else [p]
        reconcile(gcs, volume, prefixes, report, args.workers)
    if args.export:
        for p in args.export:
            export_back(volume, gcs, p, report, args.workers)
    report.seconds = round(time.monotonic() - t0, 2)
    return report


def _csv_env(name: str) -> list[str]:
    return [x for x in os.environ.get(name, "").split(",") if x]


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(description="Copy landed files between GCS and the Volume.")
    p.add_argument("--gcs", default=os.environ.get("GRIDWATCH_GCS_BUCKET"))
    p.add_argument(
        "--volume",
        default=os.environ.get(
            "GRIDWATCH_VOLUME_ROOT", "/Volumes/workspace/gridwatch_bronze/landing"
        ),
    )
    p.add_argument(
        "--subscription", action="append", default=_csv_env("GRIDWATCH_SYNC_SUBSCRIPTIONS")
    )
    p.add_argument(
        "--reconcile",
        action="append",
        default=_csv_env("GRIDWATCH_SYNC_RECONCILE"),
        help="'live' (recent dated folders of bronze/normalized) or a prefix, e.g. bronze/history/",
    )
    p.add_argument("--export", action="append", default=_csv_env("GRIDWATCH_SYNC_EXPORT"))
    p.add_argument(
        "--reconcile-window",
        type=int,
        default=int(os.environ.get("GRIDWATCH_SYNC_RECONCILE_WINDOW", "60")),
        help="reconcile only when the UTC minute is below this (5 = once per hour)",
    )
    p.add_argument("--days", type=int, default=int(os.environ.get("GRIDWATCH_SYNC_DAYS", "2")))
    p.add_argument("--max-events", type=int, default=2000)
    p.add_argument("--workers", type=int, default=8)
    args = p.parse_args(argv)
    if not args.gcs:
        p.error("--gcs (or GRIDWATCH_GCS_BUCKET) is required")
    report = run(args)
    severity = "ERROR" if report.errors else "INFO"
    print(json.dumps({"severity": severity, "event": "volume_sync", **asdict(report)}), flush=True)
    return 1 if report.errors else 0


if __name__ == "__main__":
    sys.exit(main())
