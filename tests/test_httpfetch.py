from datetime import UTC, datetime

import pytest
import requests

from ingest.httpfetch import FetchError, backoff_delay, fetch, parse_retry_after


class FakeResponse:
    def __init__(self, status_code, content=b"", headers=None):
        self.status_code = status_code
        self.content = content
        self.headers = headers or {}


class FakeSession:
    """Returns scripted responses (or raises scripted exceptions) in order."""

    def __init__(self, script):
        self.script = list(script)
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append(kwargs.get("headers", {}))
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def _fetch(session, **kw):
    sleeps = []
    result = fetch("http://x/y.csv", session=session, sleep=sleeps.append, rng=lambda: 1.0, **kw)
    return result, sleeps


def test_ok_returns_content_and_last_modified():
    s = FakeSession(
        [FakeResponse(200, b"a,b\n", {"Last-Modified": "Wed, 18 Nov 2026 01:01:01 GMT"})]
    )
    res, sleeps = _fetch(s)
    assert res.status == "ok" and res.content == b"a,b\n" and res.attempts == 1
    assert res.last_modified == "Wed, 18 Nov 2026 01:01:01 GMT"
    assert sleeps == []
    assert "GridWatch" in s.calls[0]["User-Agent"]


def test_conditional_get_sends_header_and_handles_304():
    s = FakeSession([FakeResponse(304)])
    res, _ = _fetch(s, if_modified_since="Wed, 18 Nov 2026 01:01:01 GMT")
    assert s.calls[0]["If-Modified-Since"] == "Wed, 18 Nov 2026 01:01:01 GMT"
    assert res.status == "not_modified" and res.content is None


def test_404_is_not_retried():
    s = FakeSession([FakeResponse(404)])
    res, sleeps = _fetch(s)
    assert res.status == "not_found" and res.attempts == 1 and sleeps == []


def test_429_honors_retry_after_seconds():
    s = FakeSession([FakeResponse(429, headers={"Retry-After": "7"}), FakeResponse(200, b"ok")])
    res, sleeps = _fetch(s)
    assert res.status == "ok" and res.attempts == 2
    assert sleeps == [7.0]


def test_retry_after_is_capped():
    s = FakeSession([FakeResponse(503, headers={"Retry-After": "3600"}), FakeResponse(200, b"ok")])
    _, sleeps = _fetch(s, max_delay=30)
    assert sleeps == [30]


def test_5xx_and_connection_errors_back_off_exponentially_then_succeed():
    s = FakeSession(
        [
            FakeResponse(502),
            requests.ConnectionError("reset"),
            FakeResponse(500),
            FakeResponse(200, b"ok"),
        ]
    )
    res, sleeps = _fetch(s, base_delay=1.0)
    assert res.attempts == 4
    assert sleeps == [1.0, 2.0, 4.0]  # rng=1.0 -> upper bound of full jitter


def test_gives_up_after_max_attempts():
    s = FakeSession([FakeResponse(503)] * 3)
    with pytest.raises(FetchError, match="after 3 attempts"):
        _fetch(s, max_attempts=3)


def test_non_retryable_status_raises_immediately():
    s = FakeSession([FakeResponse(403)])
    with pytest.raises(FetchError, match="not retryable"):
        _fetch(s)
    assert len(s.calls) == 1


def test_parse_retry_after_http_date():
    now = datetime(2026, 11, 18, 1, 0, 0, tzinfo=UTC)
    assert parse_retry_after("Wed, 18 Nov 2026 01:00:30 GMT", now=now) == 30.0
    assert parse_retry_after("Wed, 18 Nov 2026 00:59:00 GMT", now=now) == 0.0
    assert parse_retry_after("garbage") is None
    assert parse_retry_after(None) is None


def test_backoff_delay_is_capped():
    assert backoff_delay(10, base=1.0, cap=60.0, rng=lambda: 1.0) == 60.0
    assert backoff_delay(1, base=1.0, cap=60.0, rng=lambda: 0.5) == 0.5


class FakeClock:
    """Monotonic clock that advances by the read timeout on every timed-out request."""

    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


class SlowSession:
    """Every request hangs until its read timeout, then raises (an upstream outage)."""

    def __init__(self, clock):
        self.clock, self.timeouts = clock, []

    def get(self, url, **kwargs):
        connect, read = kwargs["timeout"]
        self.timeouts.append(read)
        self.clock.now += read
        raise requests.ReadTimeout("Read timed out.")


def test_deadline_bounds_retries_and_cuts_the_last_read_timeout():
    clock = FakeClock()
    s = SlowSession(clock)
    sleeps = []

    def sleep(d):
        sleeps.append(d)
        clock.now += d

    with pytest.raises(FetchError, match="deadline reached after 2 attempts"):
        fetch("http://x/y", session=s, sleep=sleep, rng=lambda: 1.0, deadline=100.0, clock=clock)
    # 60 s, sleep 1 s, then only 39 s were left (100 - 61), so the read timeout was cut to
    # 34 s (minus the 5 s connect timeout); after it no attempt fits.
    assert s.timeouts == [60.0, 34.0]
    assert clock.now <= 100.0


def test_no_attempt_starts_without_enough_time_left():
    clock = FakeClock()
    clock.now = 95.0
    s = SlowSession(clock)
    with pytest.raises(FetchError, match="deadline reached after 0 attempts"):
        fetch("http://x/y", session=s, sleep=lambda d: None, deadline=100.0, clock=clock)
    assert s.timeouts == []


def test_deadline_does_not_change_a_fast_success():
    s = FakeSession([FakeResponse(503), FakeResponse(200, b"ok")])
    res, sleeps = _fetch(s, deadline=1e9, clock=lambda: 0.0)
    assert res.status == "ok" and res.attempts == 2 and sleeps == [1.0]
