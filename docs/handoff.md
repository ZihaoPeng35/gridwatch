# Hand-off: the last ~20 % (Dec 1 – Dec 3)

The pipeline is built and running end to end. None of the items below blocks it. Each item says
what is needed, where to start, and how to check it. Ask in the team chat before changing
anything under `ingest/`, `lake/`, `streaming/`, `batch/` or `models/`. Those parts are live.

## Read first (15 min)

- `README.md`: the architecture diagram and the re-deploy order.
- `docs/interfaces.md`: the contracts. Every table and column name you will query is there.
- `docs/plan.md`: scope decisions. Data is scoped for the demo, not complete: EIA from 2015,
  NYISO nodal prices from 2024, station temperatures (NOAA ISD) from 2015, forecast and ERA5
  temperatures from 2023-07.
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
  The forecast temperature error is measured against ERA5 (grid vs grid). First look (Nov 26, ~70 % of the
  weather landed): the load-forecast error barely rises with the temperature-forecast error across all BAs
  (lift about 1.0 up to 6 °F), but some BAs do show it (AECI, SC, DUK: miss hours carry 20–30 % larger
  temperature errors). That contrast is the story: re-run once the weather is complete.
- **Q3:** use the zone-level page for the DA vs RT gap and the cost of miss hours. Node level is optional (2024+).
- **Q4:** take a screenshot of the live panel during the recording window. It has two tiers:
  - **Elevated:** above the p90 norm for the same month, hour and temperature regime. About 1 in 6 BA-hours.
  - **Alert:** 1.5× the norm or more. About 1 in 13 BA-hours.

  The threshold is `ALERT_RATIO` in `app/queries.py`.
- **Check:** every number in the deck has an "SQL behind this" query in the app, or a file in `docs/evidence/`.

### 3. Streamlit polish (stage 4 owner)

- **Scope:** chart titles and units, wording, colours, the About page. Do not change the SQL files without re-running `pytest tests/test_app.py`.
- **Deploy:** run `snow streamlit deploy gridwatch_app --replace -c gridwatch` from `app/`.

### 4. EDA write-up (stage 2 owner)

- **Source:** `docs/evidence/eda/eda.json`, produced by the batch `eda` step.
- **Deliverable:** 4–6 charts or tables on shape, distributions, missing values, outliers and surprises.
- **Surprises already found** (all in `eda.json`):
  - LDWP/SPA forecast errors above 300 %. Seven BAs (PSEI −36 %, FPC, PSCO, FMPP, SEC, WACM, GVL) carry a persistent bias and are flagged `dq_suspect`.
  - SEC reports 9,267 hours of non-positive demand.
  - 91 % of look-ahead RT prices are revised after first sight, vs 0.2 % of prices first seen after the fact.
  - The DST fall-back day has 25 zone-hours with 0 duplicate keys.
  - NYISO congestion has the opposite sign: the regression slope is −1.000.
  - NOAA station vs ERA5 temperature: mean difference −0.02 °F, mean absolute 2.33 °F, correlation 0.984.
  - EIA NYIS demand vs the sum of NYISO zone loads: median difference 0.32 % over 98,497 hours (`docs/evidence/lake/cross_source.json`).

### 5. Data model slide and reconciliation story (stage 3 owner)

- **Grain:** show why `FACT_BA_HOUR` is the grain (BA × hour) and how SCD2 works in Cloud SQL and in `DIM_BA` / `BRIDGE_BA_WEATHER`. The evidence is in `docs/evidence/cloudsql/`.
- **SCD2 examples from the real data:**
  - 12 BAs retired between 2015 and 2026, for example OVEC (2018) and WACM / WAUW (2026-04). They keep a closed version; `IS_LATEST` still labels their history.
  - Three offshore wind price nodes (Empire Wind 1-1/1-2, Sunrise Wind) first appeared on 2026-11-23.
  - Evidence: `docs/evidence/scd2/price_node_lifecycle.csv`.
- **Reconciliation:** the latest result is **195/195 checks passed** (`docs/evidence/reconciliation/reconciliation_20261126.*`). Tell the story of the bugs it caught:
  1. A mid-hour Gold window created 2,282 duplicate keys.
  2. An RT filter read 5 minutes past the window end and created partial hours.
  3. Alerts that Gold had cleared stayed in Snowflake, because exports carry only rows that exist.
  4. A PRIMARY KEY made `LOCAL_HOUR` NOT NULL and rejected the norm's fallback rows.

  Each one now has a fix and a guard. `docs/interfaces.md` ("Exports") explains how revisions are reconciled.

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
