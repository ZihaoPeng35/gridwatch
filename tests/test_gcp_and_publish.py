"""GCS sink semantics and the publish-once event logic, without touching GCP."""

from datetime import UTC, datetime

import pytest

from ingest import landing
from ingest.nyiso_poller import run_once

NOW = datetime(2026, 11, 18, 1, 2, tzinfo=UTC)
LM = "Wed, 18 Nov 2026 01:01:01 GMT"


# ------------------------------------------------------------- fake google-cloud-storage
class _PreconditionFailed(Exception):
    pass


class FakeBlob:
    def __init__(self, store, name):
        self.store, self.name = store, name

    def exists(self):
        return self.name in self.store

    def upload_from_string(self, data, content_type=None, if_generation_match=None):
        if if_generation_match == 0 and self.name in self.store:
            raise _PreconditionFailed(self.name)
        self.store[self.name] = (data, content_type)

    def download_as_bytes(self):
        from google.api_core.exceptions import NotFound

        if self.name not in self.store:
            raise NotFound(self.name)
        return self.store[self.name][0]


class FakeBucket:
    def __init__(self):
        self.store = {}

    def blob(self, name):
        return FakeBlob(self.store, name)


class FakeClient:
    def __init__(self):
        self.b = FakeBucket()

    def bucket(self, name):
        return self.b


@pytest.fixture
def gcs(monkeypatch):
    google_exceptions = pytest.importorskip("google.api_core.exceptions")
    monkeypatch.setattr(google_exceptions, "PreconditionFailed", _PreconditionFailed)
    from ingest.gcp import GcsSink

    client = FakeClient()
    return GcsSink("gw-bucket", prefix="landing", client=client), client.b.store


def test_gcs_put_if_absent_is_create_only(gcs):
    sink, store = gcs
    assert sink.put_if_absent("bronze/x.csv.gz", b"one") is True
    assert sink.put_if_absent("bronze/x.csv.gz", b"two") is False  # 412 -> already landed
    assert store["landing/bronze/x.csv.gz"] == (b"one", "application/gzip")
    assert sink.uri("bronze/x.csv.gz") == "gs://gw-bucket/landing/bronze/x.csv.gz"
    assert sink.read("missing") is None


# ------------------------------------------------------------- publish-once logic
class Resp:
    def __init__(self, status_code, content=b"", headers=None):
        self.status_code, self.content, self.headers = status_code, content, headers or {}


class FakeNyiso:
    def __init__(self, files):
        self.files = files

    def get(self, url, headers=None, timeout=None):
        name = url.rsplit("/", 1)[-1]
        if name not in self.files:
            return Resp(404)
        return Resp(200, self.files[name], {"Last-Modified": LM})


def test_event_published_once_per_file_version(tmp_path, fixture_bytes):
    sink = landing.LocalSink(tmp_path)
    nyiso = FakeNyiso({"20261117realtime_zone.csv": fixture_bytes("realtime_zone_lookahead.csv")})
    events = []

    [r1] = run_once(["realtime_zone"], sink=sink, session=nyiso, now=NOW, publish=events.append)
    [r2] = run_once(["realtime_zone"], sink=sink, session=nyiso, now=NOW, publish=events.append)

    assert r1.published and not r2.published
    assert len(events) == 1
    e = events[0]
    assert e["event"] == "file_landed" and e["dataset"] == "realtime_zone"
    assert e["records"] == 5 and e["lag_seconds"] == 120.0
    assert e["raw_uri"].startswith("bronze/raw/nyiso/realtime_zone/2026-11-17/")


def test_failed_publish_is_retried_next_run(tmp_path, fixture_bytes):
    sink = landing.LocalSink(tmp_path)
    nyiso = FakeNyiso({"20261117realtime_zone.csv": fixture_bytes("realtime_zone_lookahead.csv")})

    def broken(event):
        raise TimeoutError("pubsub down")

    [r1] = run_once(["realtime_zone"], sink=sink, session=nyiso, now=NOW, publish=broken)
    assert r1.status == "publish_error" and r1.raw_written and not r1.published

    events = []
    for f in (tmp_path / "_state").rglob("*.json"):
        f.unlink()  # force a re-fetch; content is unchanged
    [r2] = run_once(["realtime_zone"], sink=sink, session=nyiso, now=NOW, publish=events.append)
    assert r2.status == "unchanged" and r2.published and len(events) == 1


def test_nothing_published_for_missing_files(tmp_path):
    events = []
    results = run_once(
        ["damlbmp_zone"], sink=landing.LocalSink(tmp_path), session=FakeNyiso({}), now=NOW,
        publish=events.append,
    )  # fmt: skip
    assert {r.status for r in results} == {"not_published"} and events == []
