# GridWatch

When, where and in what weather do U.S. day-ahead electricity demand forecasts miss, what
does a miss cost, and can we flag misses live?

ADSP 31011 Cloud-Native Data Engineering (UChicago, Autumn 2026), Team 5 "Jet2 Holiday".
Project context and rules for contributors: [`CLAUDE.md`](CLAUDE.md).
Stage interfaces: [`docs/interfaces.md`](docs/interfaces.md).

## Layout

| Folder | Stage | Contents |
|---|---|---|
| `ingest/` | 1 Streaming | Pollers for NYISO / EIA-930 / weather, landing sinks |
| `streaming/` | 1 Streaming | Databricks Structured Streaming jobs |
| `batch/` | 2 Lakehouse | Historical backfill, Bronze → Silver → Gold |
| `models/` | 3 Model | Cloud SQL + Snowflake DDL and loads |
| `app/` | 4 Serving | Streamlit app, MCP server |
| `docs/` | all | Interfaces, design notes, `evidence/` exported before teardown |
| `tests/` | all | pytest; fixtures are synthetic (no NYISO raw data in git) |
| `tools/` | all | Source validation, deploy and teardown scripts |

## Quick start

```bash
python -m venv .venv
.venv/bin/pip install -e ".[dev]"      # Windows: .venv\Scripts\pip
pytest
ruff check . && ruff format --check .
python -m ingest.nyiso_poller --sink local:data/landing   # lands into data/ (gitignored)
```

## Data sources and attribution

- U.S. Energy Information Administration, Hourly Electric Grid Monitor (EIA-930). Public domain.
- NYISO public market data. Used academically with attribution; raw files are not redistributed.
- Open-Meteo (CC BY 4.0); National Weather Service (public domain); U.S. Census Bureau.
