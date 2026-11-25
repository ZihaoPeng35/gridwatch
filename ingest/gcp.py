"""GCP adapters for the landing seam: a GCS sink and a Pub/Sub event publisher.

Idempotency on GCS: `put_if_absent` uses the precondition `if_generation_match=0`
("create only if no live object exists"). Two pollers racing on the same content-hash
name cannot both win, and a retry after a timeout cannot overwrite: the second write
gets HTTP 412, which we treat as "already landed".

The google-cloud libraries are imported lazily so the core package (and CI) does not
need them; install with `pip install ".[gcp]"`.
"""

from __future__ import annotations

import json
from typing import Any


class GcsSink:
    def __init__(self, bucket: str, *, prefix: str = "", client: Any = None) -> None:
        if client is None:
            from google.cloud import storage

            client = storage.Client()
        self.bucket = client.bucket(bucket)
        self.prefix = prefix.strip("/")
        self.uri_root = f"gs://{bucket}" + (f"/{self.prefix}" if self.prefix else "")

    def _name(self, path: str) -> str:
        return f"{self.prefix}/{path}" if self.prefix else path

    def uri(self, path: str) -> str:
        return f"{self.uri_root}/{path}"

    def exists(self, path: str) -> bool:
        return self.bucket.blob(self._name(path)).exists()

    def put_if_absent(self, path: str, data: bytes) -> bool:
        from google.api_core.exceptions import PreconditionFailed

        blob = self.bucket.blob(self._name(path))
        try:
            blob.upload_from_string(data, content_type=_content_type(path), if_generation_match=0)
        except PreconditionFailed:
            return False
        return True

    def read(self, path: str) -> bytes | None:
        from google.api_core.exceptions import NotFound

        try:
            return self.bucket.blob(self._name(path)).download_as_bytes()
        except NotFound:
            return None

    def list_paths(self, prefix: str):
        """Sink-relative object names under `prefix`."""
        cut = len(self.prefix) + 1 if self.prefix else 0
        for blob in self.bucket.list_blobs(prefix=self._name(prefix)):
            if not blob.name.endswith("/"):
                yield blob.name[cut:]

    def put(self, path: str, data: bytes) -> None:
        self.bucket.blob(self._name(path)).upload_from_string(
            data, content_type=_content_type(path)
        )


def _content_type(path: str) -> str:
    # Deliberately no Content-Encoding: gzip, so GCS never transcodes; readers get exact bytes.
    if path.endswith(".gz"):
        return "application/gzip"
    if path.endswith(".json"):
        return "application/json"
    return "application/octet-stream"


class PubSubPublisher:
    """Publishes small JSON events. Data itself travels as files; messages say "new file"."""

    def __init__(self, topic_path: str, *, client: Any = None, timeout: float = 30.0) -> None:
        if client is None:
            from google.cloud import pubsub_v1

            client = pubsub_v1.PublisherClient()
        self.client = client
        self.topic_path = topic_path
        self.timeout = timeout

    def publish(self, event: dict, **attributes: str) -> str:
        data = json.dumps(event, separators=(",", ":")).encode()
        future = self.client.publish(self.topic_path, data, **attributes)
        return future.result(timeout=self.timeout)  # raises on failure -> run marked as error
