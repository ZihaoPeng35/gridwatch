"""EIA poller: pagination, key hygiene, idempotent landing, schema drift."""

import gzip
import json
from datetime import UTC, datetime
from urllib.parse import parse_qs, urlparse

from ingest import eia, landing
from ingest.eia_poller import run_once

NOW = datetime(2026, 11, 18, 2, 15, tzinfo=UTC)
KEY = "sEcReTkEy123"


def _row(ba, typ, period, value):
    return {"period": period, "respondent": ba, "respondent-name": f"{ba} name", "type": typ,
            "type-name": typ, "value": value, "value-units": "megawatthours"}  # fmt: skip


ROWS = [
    _row("NYIS", "D", "2026-11-18T00", "15000"),
    _row("NYIS", "DF", "2026-11-18T00", "14800"),
    _row("NYIS", "D", "2026-11-18T01", None),  # blank demand
    _row("PJM", "D", "2026-11-18T01", "90000"),
    _row("PJM", "DF", "2026-11-19T01", "91000"),  # future forecast hour
]


class FakeEia:
    """Serves ROWS in pages of `page` rows, echoing the key like a careless API might."""

    def __init__(self, rows, page=2):
        self.rows, self.page, self.urls = rows, page, []

    def get(self, url, headers=None, timeout=None):
        self.urls.append(url)
        q = parse_qs(urlparse(url).query)
        off = int(q["offset"][0])
        body = {
            "response": {"total": str(len(self.rows)), "data": self.rows[off : off + self.page]},
            "request": {"params": {"api_key": q["api_key"][0]}},
        }

        class R:
            status_code, headers = 200, {}
            content = json.dumps(body).encode()

        return R()


def test_window_covers_lookback_and_future_forecasts():
    start, end = eia.window(NOW, 48)
    assert (start, end) == ("2026-11-16T02", "2026-11-19T02")


def test_display_url_never_contains_key():
    real, shown = eia.build_url(api_key=KEY, start="a", end="b", offset=0)
    assert KEY in real and KEY not in shown and "REDACTED" in shown


def test_paginates_parses_and_scrubs_key(tmp_path):
    sink = landing.LocalSink(tmp_path)
    api = FakeEia(ROWS, page=2)
    events = []
    run = run_once(api_key=KEY, sink=sink, session=api, now=NOW, publish=events.append)

    assert run.status == "landed" and run.pages == 3 and run.records == 5
    assert run.respondents == 2 and run.null_values == 1 and run.future_records == 1
    assert run.max_demand_period_utc == "2026-11-18T01:00:00Z"
    assert run.lag_seconds == 4500.0
    assert len(events) == 1 and events[0]["event"] == "batch_landed"
    for f in tmp_path.rglob("*.gz"):  # the key must not be in anything we land
        assert KEY.encode() not in gzip.decompress(f.read_bytes())
    norm = next(tmp_path.rglob("bronze/normalized/eia/**/*.jsonl.gz"))
    first = json.loads(gzip.decompress(norm.read_bytes()).splitlines()[0])
    assert first["entity"] == "NYIS" and first["period_utc"] == "2026-11-18T00:00:00Z"


def test_rerun_with_same_data_lands_nothing_and_publishes_nothing(tmp_path):
    sink = landing.LocalSink(tmp_path)
    events = []
    run_once(api_key=KEY, sink=sink, session=FakeEia(ROWS), now=NOW, publish=events.append)
    later = datetime(2026, 11, 18, 2, 45, tzinfo=UTC)  # same hour -> same window
    run2 = run_once(api_key=KEY, sink=sink, session=FakeEia(ROWS), now=later, publish=events.append)
    assert run2.status == "unchanged" and not run2.published and len(events) == 1


def test_revised_value_lands_new_version(tmp_path):
    sink = landing.LocalSink(tmp_path)
    run_once(api_key=KEY, sink=sink, session=FakeEia(ROWS), now=NOW)
    revised = [dict(r) for r in ROWS]
    revised[2]["value"] = "15100"  # EIA fills in the blank hour later
    run2 = run_once(api_key=KEY, sink=sink, session=FakeEia(revised), now=NOW)
    assert run2.status == "landed"
    assert len(list(tmp_path.rglob("bronze/normalized/eia/**/*.jsonl.gz"))) == 2


def test_regional_totals_are_not_bas():
    # The 13 EIA regions plus US48; real BAs such as NYIS and PJM must never be in the set.
    assert len(eia.REGIONS) == 14
    assert {"US48", "NY", "TEX"} <= eia.REGIONS
    assert not {"NYIS", "PJM", "ERCO", "ISNE"} & eia.REGIONS


def test_schema_drift_is_reported():
    class Broken:
        def get(self, url, headers=None, timeout=None):
            class R:
                status_code, headers, content = 200, {}, b'{"error": "invalid api_key"}'

            return R()

    run = run_once(api_key=KEY, sink=landing.LocalSink("unused"), session=Broken(), now=NOW)
    assert run.status == "schema_drift" and KEY not in (run.error or "")


def test_upstream_outage_ends_inside_the_deadline_with_an_error(tmp_path):
    """EIA outage of Nov 26, 2026: every request timed out after 60 s and the Cloud Run task was
    killed at 300 s. With the deadline the run gives up in time and reports the error."""
    import requests

    clock = {"t": 0.0}

    class Hanging:
        def get(self, url, headers=None, timeout=None):
            clock["t"] += timeout[1]
            raise requests.ReadTimeout("Read timed out.")

    run = run_once(
        api_key=KEY, sink=landing.LocalSink(tmp_path), session=Hanging(), now=NOW,
        deadline_s=240.0, clock=lambda: clock["t"], sleep=lambda s: clock.update(t=clock["t"] + s),
    )  # fmt: skip
    assert run.status == "error" and "deadline reached" in run.error
    assert KEY not in run.error
    assert clock["t"] <= 240.0
    assert not list(tmp_path.rglob("*.gz"))  # nothing landed, so nothing half-written
