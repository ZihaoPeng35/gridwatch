"""HTTP fetch with retries, backoff and conditional GET.

Why this shape:
- Transient failures (429, 5xx, timeouts, resets) are retried with exponential backoff
  and *full jitter*, so many pollers restarting together do not hammer the server in sync.
- 429/503 may send Retry-After; we honor it (capped) instead of guessing.
- 404 is not an error for us: a daily file for a date that has not started yet simply
  does not exist. It is returned as a status, never retried.
- If-Modified-Since lets an unchanged file come back as a tiny 304 instead of 14 MB.
- An optional deadline bounds the whole call, retries included. Without it, 5 attempts x a
  60 s read timeout can outlast the Cloud Run task timeout: the platform then kills the task
  mid-retry, the run's summary is never logged, and the task is retried for nothing.
"""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Literal, Protocol

import requests

log = logging.getLogger(__name__)

USER_AGENT = "GridWatch/0.1 (academic research project; ADSP 31011)"
RETRY_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
RETRY_EXCEPTIONS = (requests.ConnectionError, requests.Timeout)
MIN_READ_S = 5.0  # an attempt with less read time than this left before the deadline is skipped


class FetchError(RuntimeError):
    """Raised when a request still fails after all retries, or fails permanently."""


class _Session(Protocol):
    def get(self, url: str, **kwargs) -> requests.Response: ...


@dataclass(frozen=True)
class FetchResult:
    url: str
    status: Literal["ok", "not_modified", "not_found"]
    http_status: int
    content: bytes | None
    last_modified: str | None
    attempts: int


def parse_retry_after(value: str | None, *, now: datetime | None = None) -> float | None:
    """Retry-After is either delta-seconds or an HTTP-date (RFC 9110 section 10.2.3)."""
    if not value:
        return None
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    now = now or datetime.now(UTC)
    return max(0.0, (when - now).total_seconds())


def backoff_delay(attempt: int, *, base: float, cap: float, rng: Callable[[], float]) -> float:
    """Full-jitter exponential backoff: uniform(0, min(cap, base * 2**(attempt-1)))."""
    return rng() * min(cap, base * (2 ** (attempt - 1)))


def fetch(
    url: str,
    *,
    session: _Session | None = None,
    if_modified_since: str | None = None,
    max_attempts: int = 5,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    timeout: tuple[float, float] = (5.0, 60.0),
    sleep: Callable[[float], None] = time.sleep,
    rng: Callable[[], float] = random.random,
    display_url: str | None = None,
    deadline: float | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> FetchResult:
    """GET with retries. Pass `display_url` when `url` carries a secret (API key): only the
    display form ever reaches logs, errors and the returned result.

    `deadline` is a `clock()` value. No attempt starts with less than connect + MIN_READ_S
    left, the read timeout of an attempt is cut to the time left, and no backoff sleep runs
    past it; then FetchError says "deadline reached"."""
    session = session or requests.Session()
    shown = display_url or url
    headers = {"User-Agent": USER_AGENT}
    if if_modified_since:
        headers["If-Modified-Since"] = if_modified_since

    last_problem = "no attempt made"

    def out_of_time(extra: float = 0.0) -> bool:
        return deadline is not None and clock() + extra + timeout[0] + MIN_READ_S > deadline

    for attempt in range(1, max_attempts + 1):
        attempt_timeout = timeout
        if deadline is not None:
            if out_of_time():
                raise FetchError(
                    f"GET {shown}: deadline reached after {attempt - 1} attempts: {last_problem}"
                )
            attempt_timeout = (timeout[0], min(timeout[1], deadline - clock() - timeout[0]))
        try:
            resp = session.get(url, headers=headers, timeout=attempt_timeout)
        except RETRY_EXCEPTIONS as exc:
            last_problem = f"{type(exc).__name__}: {exc}".replace(url, shown)
            delay = backoff_delay(attempt, base=base_delay, cap=max_delay, rng=rng)
        else:
            code = resp.status_code
            last_modified = resp.headers.get("Last-Modified")
            if code == 200:
                return FetchResult(shown, "ok", code, resp.content, last_modified, attempt)
            if code == 304:
                return FetchResult(shown, "not_modified", code, None, if_modified_since, attempt)
            if code == 404:
                return FetchResult(shown, "not_found", code, None, None, attempt)
            if code not in RETRY_STATUSES:
                raise FetchError(f"GET {shown} -> HTTP {code} (not retryable)")
            last_problem = f"HTTP {code}"
            hinted = parse_retry_after(resp.headers.get("Retry-After"))
            delay = (
                min(hinted, max_delay)
                if hinted is not None
                else backoff_delay(attempt, base=base_delay, cap=max_delay, rng=rng)
            )

        if attempt < max_attempts:
            if out_of_time(delay):
                raise FetchError(
                    f"GET {shown}: deadline reached after {attempt} attempts: {last_problem}"
                )
            log.warning(
                "retrying %s after %s (attempt %d/%d, sleep %.1fs)",
                shown,
                last_problem,
                attempt,
                max_attempts,
                delay,
            )
            sleep(delay)

    raise FetchError(f"GET {shown} failed after {max_attempts} attempts: {last_problem}")
