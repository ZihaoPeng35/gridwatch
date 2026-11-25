"""Landing: where fetched files go, under names that make re-runs harmless.

Idempotency design:
- Every artifact is named by the SHA-256 of the *raw bytes NYISO served*. Fetch the
  same file twice -> same name -> second write is skipped. The file changed -> new name
  -> a new immutable version (which is how we keep revision history in Bronze).
- Each artifact is written with "create only if absent" and checked independently,
  so a run that crashed half-way is completed by the next run, never duplicated.
- gzip uses mtime=0 so identical input gives byte-identical output.

`Sink` is the seam for GCS / Databricks Volume implementations (stage 1 step 4); the
local one is used for development and tests.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
from datetime import date
from pathlib import Path
from typing import Protocol


class Sink(Protocol):
    def exists(self, path: str) -> bool: ...

    def put_if_absent(self, path: str, data: bytes) -> bool:
        """Write `data` at `path` unless it already exists. Return True if written."""
        ...

    def read(self, path: str) -> bytes | None: ...

    def put(self, path: str, data: bytes) -> None:
        """Overwrite. Only for small mutable state (e.g. last Last-Modified seen)."""
        ...

    # Optional (used by ingest.volume_sync): def list_paths(self, prefix: str) -> Iterable[str]


class LocalSink:
    def __init__(self, root: str | os.PathLike) -> None:
        self.root = Path(root)

    def _full(self, path: str) -> Path:
        full = (self.root / path).resolve()
        if self.root.resolve() not in full.parents:
            raise ValueError(f"path escapes sink root: {path}")
        return full

    def exists(self, path: str) -> bool:
        return self._full(path).exists()

    def put_if_absent(self, path: str, data: bytes) -> bool:
        full = self._full(path)
        if full.exists():
            return False
        self.put(path, data)
        return True

    def read(self, path: str) -> bytes | None:
        full = self._full(path)
        return full.read_bytes() if full.exists() else None

    def list_paths(self, prefix: str):
        """Sink-relative file paths under `prefix` (a directory-style prefix), sorted."""
        base = self._full(prefix.rstrip("/") or ".")
        if not base.exists():
            return
        for f in sorted(base.rglob("*")):
            if f.is_file() and not f.name.endswith(".tmp"):
                yield f.relative_to(self.root.resolve()).as_posix()

    def put(self, path: str, data: bytes) -> None:
        full = self._full(path)
        full.parent.mkdir(parents=True, exist_ok=True)
        tmp = full.with_name(full.name + ".tmp")
        tmp.write_bytes(data)
        os.replace(tmp, full)  # atomic rename: readers never see a half-written file


def content_digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def gzip_deterministic(data: bytes) -> bytes:
    return gzip.compress(data, compresslevel=6, mtime=0)


def raw_path(source: str, dataset: str, file_date: date, digest: str) -> str:
    return (
        f"bronze/raw/{source}/{dataset}/{file_date:%Y-%m-%d}/"
        f"{dataset}_{file_date:%Y%m%d}_{digest[:16]}.csv.gz"
    )


def normalized_path(source: str, dataset: str, file_date: date, digest: str) -> str:
    return (
        f"bronze/normalized/{source}/{dataset}/{file_date:%Y-%m-%d}/"
        f"{dataset}_{file_date:%Y%m%d}_{digest[:16]}.jsonl.gz"
    )


def published_path(source: str, dataset: str, file_date: date, digest: str) -> str:
    return f"_published/{source}/{dataset}/{file_date:%Y-%m-%d}/{digest[:16]}"


def state_path(source: str, dataset: str, file_date: date) -> str:
    return f"_state/{source}/{dataset}/{file_date:%Y-%m-%d}.json"


def to_jsonl(records: list[dict]) -> bytes:
    return "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in records).encode()
