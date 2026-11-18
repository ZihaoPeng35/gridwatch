# Works in Cloud Shell / Linux / GitHub Actions. On Windows, run the commands directly
# with .venv\Scripts\python.exe (see README).
PY ?= python

.PHONY: install lint fmt test nyiso-local

install:
	$(PY) -m pip install -e ".[dev]"

lint:
	ruff check .
	ruff format --check .

fmt:
	ruff check --fix .
	ruff format .

test:
	pytest

nyiso-local:
	$(PY) -m ingest.nyiso_poller --sink local:data/landing
