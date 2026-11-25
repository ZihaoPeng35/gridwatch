# Hand-off: the last ~20 % (Dec 1 – Dec 3)

The pipeline is built and running end to end. None of the items below blocks it. Each item says
what is needed, where to start, and how to check it. Ask in the team chat before changing
anything under `ingest/`, `lake/`, `streaming/`, `batch/` or `models/`. Those parts are live.

## Read first (15 min)

- `README.md`: the architecture diagram and the re-deploy order.
- `docs/interfaces.md`: the contracts. Every table and column name you will query is there.
- `docs/plan.md`: scope decisions. Data is scoped for the demo, not complete: EIA from 2015,
  NYISO nodal prices from 2024, weather from 2023-07.
- `docs/evidence/`: numbers already measured (stream behaviour, reconciliation, Cloud SQL SCD2).

## Access

| What | How |
|---|---|
| Streamlit app | Snowsight → Projects → Streamlit → `GRIDWATCH_APP` (ask Edgar for a Snowflake user with role `GRIDWATCH_RO`) |
| Demo mode, no account needed | `GRIDWATCH_DEMO=1 .venv/Scripts/python -m streamlit run app/streamlit_app.py` |
| Claude over MCP | `app/README.md`. The server is read-only and allows one SELECT on `GRIDWATCH.DW/OPS` |
| Databricks tables | `workspace.gridwatch_{bronze,silver,gold,ops}`. Edgar runs queries with `tools/dbsql.py` |

## Items

### 1. Final presentation deck and speaker scripts (all; each member presents a stage)

- **Length:** about 15 min in total, every member speaks. Rough split: streaming 3–4 min, lakehouse 3–4 min, model and warehouse 3–4 min, analytics and demo 4 min.
- **Each stage covers:** what it does, the design choice and why, and one number from `docs/evidence/`.
- **Done when:** the deck and a script per member exist locally. Decks stay out of git (team rule).

### 2. Findings storyline for Q1–Q4 (stage 4 owner)

- **Q1:** run the Q1 pages and pick 3 findings, for example which BAs miss most, which seasons and hours, and how zones compare with the NYISO system.
- **Q2:** use the temperature-error bins and the regression page. This covers 2023-07 onward, where weather data exists.
- **Q3:** use the zone-level page for the DA vs RT gap and the cost of miss hours. Node level is optional (2024+).
- **Q4:** take a screenshot of the live panel during the recording window.
- **Check:** every number in the deck has an "SQL behind this" query in the app, or a file in `docs/evidence/`.

### 3. Streamlit polish (stage 4 owner)

- **Scope:** chart titles and units, wording, colours, the About page. Do not change the SQL files without re-running `pytest tests/test_app.py`.
- **Deploy:** run `snow streamlit deploy gridwatch_app --replace -c gridwatch` from `app/`.

### 4. EDA write-up (stage 2 owner)

- **Source:** `docs/evidence/eda/eda.json`, produced by the batch `eda` step.
- **Deliverable:** 4–6 charts or tables on shape, distributions, missing values, outliers and surprises.
- **Surprises already found:** LDWP/SPA forecast errors above 300 % (flagged `dq_suspect`), 91 % of look-ahead RT prices revised after first sight, and the DST fall-back hour resolved with 0 duplicate keys.

### 5. Data model slide and reconciliation story (stage 3 owner)

- **Grain:** show why `FACT_BA_HOUR` is the grain (BA × hour) and how SCD2 works in Cloud SQL and in `DIM_BA` / `BRIDGE_BA_WEATHER`. The evidence is in `docs/evidence/cloudsql/`.
- **Reconciliation:** show `OPS.RECONCILIATION` (passed vs failed checks) and explain the window-alignment bug it caught.

### 6. Optional

- A live NWS observation poller for the Q4 panel. It needs a 4th Cloud Scheduler job, about $0.10/month.
- An architecture diagram as an image for the deck, from the ASCII version in `README.md`.
- A data dictionary page built from `docs/interfaces.md`.

## Recording day (Dec 5) checklist

1. Run `tools\gcp\status.ps1`: all schedulers ENABLED, 0 failed executions.
2. Set the Snowflake task to every 15 minutes:
   ```
   python -m models.snowflake.deploy apply --files 05 --var "TASK_SCHEDULE=15 MINUTE"
   ```
   Then run `ALTER TASK GRIDWATCH.OPS.LOAD_ALL_TASK RESUME`.
3. Start Cloud SQL: `gcloud sql instances patch gridwatch-ref --activation-policy=ALWAYS`.
4. Record the demo.
5. Export the evidence:
   - `tools\gcp\export_evidence.ps1`
   - `python tools/export_lake_evidence.py`
   - `python tools/reconcile.py`
6. Teardown:
   - Run `tools\gcp\99_teardown.ps1`, which pauses everything.
   - Run `-Delete` only after the video is submitted.
   - Run `models/snowflake/99_teardown.sql`.
