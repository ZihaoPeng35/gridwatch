# GridWatch poller image (Cloud Run job). Small, non-root, deterministic entrypoint.
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Dependencies first so code edits don't invalidate the pip layer.
COPY pyproject.toml README.md ./
COPY ingest ./ingest
# Reference CSVs (weather points for the backfill) and the Cloud SQL export/load code.
COPY models ./models
COPY lake ./lake
RUN pip install ".[gcp]"

RUN useradd --uid 10001 --no-create-home app
USER app

# Cloud Run jobs pass config through env vars (GRIDWATCH_SINK, GRIDWATCH_TOPIC, ...).
ENTRYPOINT ["python", "-m", "ingest.nyiso_poller"]
