"""volume-sync and the Files API sink: events, reconcile, export, idempotency, retries."""

import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from ingest import landing, volume_sync
from ingest.databricks_files import FilesApi, FilesApiError, VolumeSink

NOW = datetime(2026, 11, 25, 20, 0, tzinfo=UTC)
BUCKET = "bkt"
LIVE = "bronze/normalized/nyiso/pal/2026-11-25/pal_20261125_aaaa.jsonl.gz"


def _args(**kw):
    base = dict(
        gcs=BUCKET, volume="/Volumes/x", subscription=[], reconcile=[], export=[], days=2,
        max_events=100, workers=2, reconcile_window=60,
    )  # fmt: skip
    base.update(kw)
    return SimpleNamespace(**base)


class FakePubSub:
    def __init__(self, events):
        self.queue = [(f"ack{i}", json.dumps(e).encode()) for i, e in enumerate(events)]
        self.acked = []

    def pull(self, sub, n):
        out, self.queue = self.queue[:n], self.queue[n:]
        return out

    def ack(self, sub, ids):
        self.acked += ids


@pytest.fixture
def sinks(tmp_path):
    gcs, vol = landing.LocalSink(tmp_path / "gcs"), landing.LocalSink(tmp_path / "vol")
    return gcs, vol


def test_events_copy_normalized_files_and_ack(sinks):
    gcs, vol = sinks
    gcs.put(LIVE, b"data")
    ps = FakePubSub(
        [
            {"event": "file_landed", "normalized_uri": f"gs://{BUCKET}/{LIVE}"},
            {"event": "batch_landed"},  # old EIA event without a uri: skipped but acked
        ]
    )
    rep = volume_sync.run(
        _args(subscription=["s"]), gcs=gcs, volume=vol, pubsub=(ps.pull, ps.ack), now=NOW
    )
    assert vol.read(LIVE) == b"data"
    assert rep.copied_to_volume == 1 and rep.events_skipped == 1 and len(ps.acked) == 2


def test_failed_copy_is_not_acked_so_pubsub_redelivers(sinks):
    gcs, vol = sinks  # the file is not in GCS (yet): copy fails -> no ack
    ps = FakePubSub([{"normalized_uri": f"gs://{BUCKET}/{LIVE}"}])
    rep = volume_sync.run(
        _args(subscription=["s"]), gcs=gcs, volume=vol, pubsub=(ps.pull, ps.ack), now=NOW
    )
    assert ps.acked == [] and rep.errors


def test_raw_files_never_go_to_the_volume(sinks):
    gcs, vol = sinks
    raw = "bronze/raw/nyiso/pal/2026-11-25/pal_20261125_aaaa.csv.gz"
    gcs.put(raw, b"raw")
    ps = FakePubSub([{"normalized_uri": f"gs://{BUCKET}/{raw}"}])
    volume_sync.run(
        _args(subscription=["s"]), gcs=gcs, volume=vol, pubsub=(ps.pull, ps.ack), now=NOW
    )
    assert not vol.exists(raw)


def test_redelivered_event_is_a_noop(sinks):
    gcs, vol = sinks
    gcs.put(LIVE, b"data")
    ev = {"normalized_uri": f"gs://{BUCKET}/{LIVE}"}
    ps = FakePubSub([ev, ev])
    rep = volume_sync.run(
        _args(subscription=["s"]), gcs=gcs, volume=vol, pubsub=(ps.pull, ps.ack), now=NOW
    )
    assert rep.copied_to_volume == 1 and rep.already_in_volume == 1


def test_reconcile_live_copies_only_missing_recent_files(sinks):
    gcs, vol = sinks
    old = "bronze/normalized/nyiso/pal/2026-11-01/pal_20261101_bbbb.jsonl.gz"
    for p in (LIVE, old):
        gcs.put(p, b"x")
    rep = volume_sync.run(_args(reconcile=["live"]), gcs=gcs, volume=vol, now=NOW)
    assert vol.exists(LIVE) and not vol.exists(old) and rep.copied_to_volume == 1
    rep2 = volume_sync.run(_args(reconcile=["live"]), gcs=gcs, volume=vol, now=NOW)
    assert rep2.copied_to_volume == 0


def test_reconcile_history_prefix_in_full(sinks):
    gcs, vol = sinks
    h = "bronze/history/nyiso/pal/2005/20050101pal_cccc.csv.gz"
    gcs.put(h, b"h")
    volume_sync.run(_args(reconcile=["bronze/history/"]), gcs=gcs, volume=vol, now=NOW)
    assert vol.read(h) == b"h"


def test_export_goes_back_to_gcs(sinks):
    gcs, vol = sinks
    e = "exports/ba_hour/run1/part-0.parquet"
    vol.put(e, b"pq")
    rep = volume_sync.run(_args(export=["exports/"]), gcs=gcs, volume=vol, now=NOW)
    assert gcs.read(e) == b"pq" and rep.copied_to_gcs == 1


def test_dated_prefixes_cover_et_and_utc_dates():
    late = datetime(2026, 11, 26, 3, 0, tzinfo=UTC)  # 22:00 ET on Nov 25
    prefixes = volume_sync.dated_prefixes(late, 1)
    assert "bronze/normalized/nyiso/pal/2026-11-25/" in prefixes
    assert "bronze/normalized/eia/region_data/2026-11-26/" in prefixes


class FakeResp:
    def __init__(self, status, body=b"", headers=None):
        self.status_code, self.content, self.headers = status, body, headers or {}
        self.text = body.decode(errors="ignore")

    def json(self):
        return json.loads(self.content)


class FakeSession:
    def __init__(self, responses):
        self.responses, self.calls = list(responses), []

    def request(self, method, url, headers=None, timeout=None, **kw):
        self.calls.append((method, url, headers))
        return self.responses.pop(0)


def test_files_api_create_only_and_retries():
    s = FakeSession([FakeResp(503), FakeResp(204), FakeResp(409)])
    api = FilesApi("adb.example.com", "tok", session=s, sleep=lambda _: None)
    assert api.upload("/Volumes/a/b/c/x.gz", b"1") is True  # after one retry
    assert api.upload("/Volumes/a/b/c/x.gz", b"1") is False  # already exists
    method, url, headers = s.calls[0]
    assert method == "PUT" and url.startswith("https://adb.example.com/api/2.0/fs/files/Volumes/")
    assert url.endswith("?overwrite=false") and headers["Authorization"] == "Bearer tok"


def test_files_api_rejects_non_volume_paths_and_reports_errors():
    api = FilesApi("h", "t", session=FakeSession([FakeResp(403, b"denied")]), sleep=lambda _: None)
    with pytest.raises(ValueError):
        api.upload("/tmp/x", b"")
    with pytest.raises(FilesApiError):
        api.upload("/Volumes/a/b/c/x", b"")


def test_volume_sink_lists_recursively_relative_to_root():
    listing = {
        "/Volumes/r/l/exports": [{"path": "/Volumes/r/l/exports/t", "is_directory": True}],
        "/Volumes/r/l/exports/t": [{"path": "/Volumes/r/l/exports/t/p.parquet"}],
    }

    class Api:
        def exists(self, path):
            return False

        def walk(self, path):
            for e in listing.get(path, []):
                yield from (self.walk(e["path"]) if e.get("is_directory") else [e["path"]])

    sink = VolumeSink(Api(), "/Volumes/r/l")
    assert list(sink.list_paths("exports/")) == ["exports/t/p.parquet"]
    with pytest.raises(ValueError):
        sink.exists("../x")


def test_reconcile_window_skips_listing_outside_the_window(sinks):
    gcs, vol = sinks
    gcs.put(LIVE, b"x")
    at_20 = datetime(2026, 11, 25, 20, 20, tzinfo=UTC)
    volume_sync.run(_args(reconcile=["live"], reconcile_window=5), gcs=gcs, volume=vol, now=at_20)
    assert not vol.exists(LIVE)
