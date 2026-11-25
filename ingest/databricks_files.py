"""Databricks Files API client and a Volume sink (the third landing sink).

Why the Files API: Databricks Free Edition has no outbound internet and cannot read GCS, so
files must be pushed into a Unity Catalog Volume from GCP. Endpoints used:
  PUT  /api/2.0/fs/files{path}?overwrite=false   create-only upload (409 = already exists)
  GET  /api/2.0/fs/files{path}                    download
  HEAD /api/2.0/fs/files{path}                    exists?
  GET  /api/2.0/fs/directories{path}              list (paginated)

`overwrite=false` gives the same idempotency guarantee as GCS `if_generation_match=0`: a
retry after a timeout, or two runs racing on one content-hash name, cannot overwrite.
The token comes from the environment (Secret Manager in Cloud Run) and is never logged.
"""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Iterator
from urllib.parse import quote, urlparse

import requests

from ingest.httpfetch import RETRY_EXCEPTIONS, RETRY_STATUSES, backoff_delay, parse_retry_after

log = logging.getLogger(__name__)


class FilesApiError(RuntimeError):
    pass


class FilesApi:
    def __init__(
        self,
        host: str,
        token: str,
        *,
        session: requests.Session | None = None,
        attempts: int = 5,
        timeout: float = 120.0,
        sleep=time.sleep,
    ) -> None:
        if not host or not token:
            raise ValueError("DATABRICKS_HOST and DATABRICKS_TOKEN are required")
        # Keep scheme + host only: workspace URLs copied from the browser may carry a path.
        parsed = urlparse(host if "://" in host else f"https://{host}")
        self.base = f"https://{parsed.netloc}"
        self.session = session or requests.Session()
        self.headers = {"Authorization": f"Bearer {token}"}
        self.attempts, self.timeout, self.sleep = attempts, timeout, sleep

    def _url(self, kind: str, path: str) -> str:
        if not path.startswith("/Volumes/"):
            raise ValueError(f"not a Volume path: {path}")
        return f"{self.base}/api/2.0/fs/{kind}{quote(path)}"

    def _request(self, method: str, url: str, **kw) -> requests.Response:
        for attempt in range(1, self.attempts + 1):
            try:
                resp = self.session.request(
                    method, url, headers=self.headers, timeout=self.timeout, **kw
                )
            except RETRY_EXCEPTIONS as exc:
                if attempt == self.attempts:
                    raise FilesApiError(
                        f"{method} failed after {attempt} attempts: {exc!r}"
                    ) from None
                self.sleep(backoff_delay(attempt, base=1.0, cap=30.0, rng=random.random))
                continue
            if resp.status_code in RETRY_STATUSES and attempt < self.attempts:
                wait = parse_retry_after(resp.headers.get("Retry-After"))
                if wait is None:
                    wait = backoff_delay(attempt, base=1.0, cap=30.0, rng=random.random)
                self.sleep(min(wait, 60.0))
                continue
            return resp
        raise AssertionError("unreachable")

    def upload(self, path: str, data: bytes) -> bool:
        """Create-only upload. True if written, False if the file already existed."""
        resp = self._request("PUT", self._url("files", path) + "?overwrite=false", data=data)
        if resp.status_code in (200, 201, 204):
            return True
        if resp.status_code == 409:
            return False
        raise FilesApiError(f"upload {path}: HTTP {resp.status_code} {resp.text[:200]}")

    def overwrite(self, path: str, data: bytes) -> None:
        resp = self._request("PUT", self._url("files", path) + "?overwrite=true", data=data)
        if resp.status_code not in (200, 201, 204):
            raise FilesApiError(f"overwrite {path}: HTTP {resp.status_code} {resp.text[:200]}")

    def download(self, path: str) -> bytes | None:
        resp = self._request("GET", self._url("files", path))
        if resp.status_code == 404:
            return None
        if resp.status_code != 200:
            raise FilesApiError(f"download {path}: HTTP {resp.status_code} {resp.text[:200]}")
        return resp.content

    def exists(self, path: str) -> bool:
        resp = self._request("HEAD", self._url("files", path))
        if resp.status_code == 404:
            return False
        if resp.status_code == 200:
            return True
        raise FilesApiError(f"head {path}: HTTP {resp.status_code}")

    def list_dir(self, path: str) -> Iterator[dict]:
        """Entries of one directory: {path, is_directory, file_size, ...}. Missing dir = empty."""
        token = None
        while True:
            params = {"page_size": 1000}
            if token:
                params["page_token"] = token
            resp = self._request("GET", self._url("directories", path.rstrip("/")), params=params)
            if resp.status_code == 404:
                return
            if resp.status_code != 200:
                raise FilesApiError(f"list {path}: HTTP {resp.status_code} {resp.text[:200]}")
            body = resp.json()
            yield from body.get("contents", [])
            token = body.get("next_page_token")
            if not token:
                return

    def walk(self, path: str) -> Iterator[str]:
        """All file paths under a directory, recursively."""
        for entry in self.list_dir(path):
            if entry.get("is_directory"):
                yield from self.walk(entry["path"])
            else:
                yield entry["path"]


class VolumeSink:
    """landing.Sink over a Volume root such as /Volumes/workspace/gridwatch_bronze/landing."""

    def __init__(self, api: FilesApi, root: str) -> None:
        self.api = api
        self.root = root.rstrip("/")

    def _full(self, path: str) -> str:
        if ".." in path.split("/"):
            raise ValueError(f"path escapes sink root: {path}")
        return f"{self.root}/{path.lstrip('/')}"

    def uri(self, path: str) -> str:
        return f"dbfs:{self._full(path)}"

    def exists(self, path: str) -> bool:
        return self.api.exists(self._full(path))

    def put_if_absent(self, path: str, data: bytes) -> bool:
        return self.api.upload(self._full(path), data)

    def read(self, path: str) -> bytes | None:
        return self.api.download(self._full(path))

    def put(self, path: str, data: bytes) -> None:
        self.api.overwrite(self._full(path), data)

    def list_paths(self, prefix: str) -> Iterator[str]:
        """Sink-relative file paths under a directory prefix (prefix must end at a '/')."""
        base = self._full(prefix).rstrip("/")
        cut = len(self.root) + 1
        for full in self.api.walk(base):
            yield full[cut:]
