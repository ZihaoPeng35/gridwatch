"""End-to-end poller behaviour against a fake NYISO, landing into a temp LocalSink."""

import gzip
import json
from datetime import UTC, datetime

import pytest

from ingest import landing
from ingest.nyiso_poller import run_once

NOW = datetime(2026, 11, 18, 1, 2, tzinfo=UTC)  # 20:02 EST Nov 17
LM = "Wed, 18 Nov 2026 01:01:01 GMT"


class Resp:
    def __init__(self, status_code, content=b"", headers=None):
        self.status_code, self.content, self.headers = status_code, content, headers or {}


class FakeNyiso:
    """Serves `files` by URL suffix; honors If-Modified-Since against a fixed Last-Modified."""

    def __init__(self, files):
        self.files = dict(files)
        self.requests = []

    def get(self, url, headers=None, timeout=None):
        self.requests.append(url)
        name = url.rsplit("/", 1)[-1]
        if name not in self.files:
            return Resp(404)
        if headers and headers.get("If-Modified-Since") == LM:
            return Resp(304)
        return Resp(200, self.files[name], {"Last-Modified": LM})


@pytest.fixture
def lookahead_csv(fixture_bytes):
    return fixture_bytes("realtime_zone_lookahead.csv")


def _landed(root):
    return sorted(p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file())


def test_first_run_lands_raw_and_normalized(tmp_path, lookahead_csv):
    sink = landing.LocalSink(tmp_path)
    nyiso = FakeNyiso({"20261117realtime_zone.csv": lookahead_csv})
    [r] = run_once(["realtime_zone"], sink=sink, session=nyiso, now=NOW)

    assert r.status == "landed" and r.raw_written and r.normalized_written
    assert r.records == 5 and r.lookahead_records == 3
    assert r.lag_seconds == 120.0  # 01:02 now minus 01:00 newest actual interval

    files = _landed(tmp_path)
    raw = next(f for f in files if f.startswith("bronze/raw/"))
    norm = next(f for f in files if f.startswith("bronze/normalized/"))
    assert raw.startswith("bronze/raw/nyiso/realtime_zone/2026-11-17/realtime_zone_20261117_")
    assert gzip.decompress((tmp_path / raw).read_bytes()) == lookahead_csv  # exact bytes kept
    rows = [json.loads(x) for x in gzip.decompress((tmp_path / norm).read_bytes()).splitlines()]
    assert len(rows) == 5 and rows[0]["source_file"] == "20261117realtime_zone.csv"


def test_second_run_is_a_cheap_no_op(tmp_path, lookahead_csv):
    sink = landing.LocalSink(tmp_path)
    nyiso = FakeNyiso({"20261117realtime_zone.csv": lookahead_csv})
    run_once(["realtime_zone"], sink=sink, session=nyiso, now=NOW)
    before = _landed(tmp_path)

    [r] = run_once(["realtime_zone"], sink=sink, session=nyiso, now=NOW)
    assert r.status == "not_modified"
    assert _landed(tmp_path) == before


def test_same_bytes_without_conditional_get_write_nothing_new(tmp_path, lookahead_csv):
    """Even if state is lost (no If-Modified-Since), content-hash names prevent duplicates."""
    sink = landing.LocalSink(tmp_path)
    nyiso = FakeNyiso({"20261117realtime_zone.csv": lookahead_csv})
    run_once(["realtime_zone"], sink=sink, session=nyiso, now=NOW)
    for state_file in (tmp_path / "_state").rglob("*.json"):
        state_file.unlink()
    before = _landed(tmp_path)

    [r] = run_once(["realtime_zone"], sink=sink, session=nyiso, now=NOW)
    assert r.status == "unchanged" and not r.raw_written and not r.normalized_written
    assert [f for f in _landed(tmp_path) if not f.startswith("_state")] == [
        f for f in before if not f.startswith("_state")
    ]


def test_revised_file_lands_as_new_version(tmp_path, lookahead_csv):
    sink = landing.LocalSink(tmp_path)
    nyiso = FakeNyiso({"20261117realtime_zone.csv": lookahead_csv})
    run_once(["realtime_zone"], sink=sink, session=nyiso, now=NOW)

    nyiso.files["20261117realtime_zone.csv"] = lookahead_csv.replace(b"46.20", b"46.90")
    for state_file in (tmp_path / "_state").rglob("*.json"):
        state_file.unlink()  # simulate a newer Last-Modified
    [r] = run_once(["realtime_zone"], sink=sink, session=nyiso, now=NOW)
    assert r.status == "landed"
    raws = [f for f in _landed(tmp_path) if f.startswith("bronze/raw/")]
    assert len(raws) == 2  # both versions kept: Bronze is the revision history


def test_crash_between_artifacts_is_completed_next_run(tmp_path, lookahead_csv):
    sink = landing.LocalSink(tmp_path)
    nyiso = FakeNyiso({"20261117realtime_zone.csv": lookahead_csv})
    run_once(["realtime_zone"], sink=sink, session=nyiso, now=NOW)
    # Simulate a crash after the raw write: normalized file and state are missing.
    for f in (tmp_path / "bronze" / "normalized").rglob("*.gz"):
        f.unlink()
    for f in (tmp_path / "_state").rglob("*.json"):
        f.unlink()

    [r] = run_once(["realtime_zone"], sink=sink, session=nyiso, now=NOW)
    assert not r.raw_written and r.normalized_written and r.status == "landed"


def test_not_published_and_header_drift_are_isolated(tmp_path, lookahead_csv):
    sink = landing.LocalSink(tmp_path)
    nyiso = FakeNyiso(
        {
            "20261117realtime_zone.csv": lookahead_csv,
            "20261117pal.csv": b'"Time Stamp","Name","Load"\n"11/17/2026 00:00:00","WEST",1\n',
        }
    )
    results = run_once(["pal", "realtime_zone", "damlbmp_zone"], sink=sink, session=nyiso, now=NOW)
    status = {(r.dataset, r.file_date): r.status for r in results}
    assert status == {
        ("pal", "2026-11-17"): "header_drift",
        ("realtime_zone", "2026-11-17"): "landed",
        ("damlbmp_zone", "2026-11-17"): "not_published",
        ("damlbmp_zone", "2026-11-18"): "not_published",  # tomorrow polled too
    }
    pal = next(r for r in results if r.dataset == "pal")
    assert pal.raw_written  # raw evidence kept even though parsing failed
    assert not (tmp_path / "_state" / "nyiso" / "pal").exists()  # retried next run
