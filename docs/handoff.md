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

- **Q1:** run the Q1 pages and pick 3 findings. Candidates, from the exported query results (`docs/evidence/warehouse/queries/`, data to Nov 26):
  - **Size matters:** the big ISOs miss least (ERCOT median APE 1.8 %, ISO-NE 1.7 %, MISO 2.5 %); small BAs miss most (OVEC 14.3 %, SPA 10.9 %, WALC 6.9 %). The median BA misses by 2.9 %.
  - **A U-shape in temperature:** median APE is 2.6 % at 35–50 °F, 3.7 % below 20 °F and 3.9 % at 90 °F or more. Extreme weather makes forecasts miss about 50 % more.
  - **Worst hours:** summer 6 pm local and winter 1–2 pm (median 3.4 %).
  - **New York:** every zone but NYC misses more than the NYISO system as a whole (MAPE 2.8 %), because zone errors partly cancel in the sum. Mohawk Valley is worst at 13.1 % (4.6×). NYC is the only zone below the system, at 2.4 %.
- **Q2:** use the temperature-error bins and the regression page. This covers 2023-07 onward, where weather data exists.
  The forecast temperature error is measured against ERA5 (grid vs grid). With the complete weather
  (Nov 26, all 120 points), the numbers tell this story:
  - **Bins:** the load-forecast error climbs with the temperature-forecast error. From 0–1 °F to 10 °F or more, mean APE goes from 4.33 % to 5.78 % (1.33×) and p90 from 9.95 % to 13.4 %.
  - **Regression:** per BA, R² is at most 1 %. The weather miss explains little of an ordinary hour; it drives the tail.
  - **Miss hours:** in 65 % of BAs, miss hours carry larger temperature errors than normal hours (median lift 1.06). The strongest are AECI 1.29, SC 1.22, DUK 1.20 and ERCO 1.19.
- **Q3:** use the zone-level page for the DA vs RT gap and the cost of miss hours. Node level is optional (2024+).
  - **The gap:** in New York City miss hours, real-time prices run $6.64/MWh above day-ahead on average; in normal hours they run $0.61 below.
  - **The cost proxy:** mis-forecast MW × the price gap comes to about $10,800 per miss hour vs $1,500 per normal hour (7×). Long Island is similar.
- **Q4:** take a screenshot of the live panel during the recording window. It has two tiers:
  - **Elevated:** above the p90 norm for the same month, hour and temperature regime. About 1 in 6 BA-hours.
  - **Alert:** 1.5× the norm or more. About 1 in 13 BA-hours.

  The threshold is `ALERT_RATIO` in `app/queries.py`.
- **Check:** every number in the deck has an "SQL behind this" query in the app, or a file in `docs/evidence/`.
  All Q1–Q4 query results were also recomputed on Databricks Gold with independent Spark SQL, and all 66 comparisons match (`docs/evidence/numbers/`, `tools/check_numbers.py`). Re-run it after any SQL change.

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
  - NOAA station vs ERA5 temperature over 3.38 M point-hours: mean difference −0.10 °F, mean absolute 2.29 °F, correlation 0.985.
  - EIA NYIS demand vs the sum of NYISO zone loads: median difference 0.32 % over 98,497 hours (`docs/evidence/lake/cross_source.json`).

### 5. Data model slide and reconciliation story (stage 3 owner)

- **Grain:** show why `FACT_BA_HOUR` is the grain (BA × hour) and how SCD2 works in Cloud SQL and in `DIM_BA` / `BRIDGE_BA_WEATHER`. The evidence is in `docs/evidence/cloudsql/`.
- **SCD2 examples from the real data:**
  - 12 BAs retired between 2015 and 2026, for example OVEC (2018) and WACM / WAUW (2026-04). They keep a closed version; `IS_LATEST` still labels their history.
  - Three offshore wind price nodes (Empire Wind 1-1/1-2, Sunrise Wind) first appeared on 2026-11-23.
  - Evidence: `docs/evidence/scd2/price_node_lifecycle.csv`.
- **Reconciliation:** the latest result is **159/159 checks passed** after the final history load (`docs/evidence/reconciliation/reconciliation_20261126.*`). Tell the story of the bugs it caught:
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

1. Sign in to gcloud if needed (`gcloud auth login`; the scripts stop early when it has expired). Then run `tools\gcp\status.ps1`: all schedulers ENABLED, 0 failed executions.
2. Set the Snowflake task to every 15 minutes:
   ```
   python -m models.snowflake.deploy apply --files 05 --var "TASK_SCHEDULE=15 MINUTE"
   ```
   Then run `ALTER TASK GRIDWATCH.OPS.LOAD_ALL_TASK RESUME`.
3. Start Cloud SQL: `gcloud sql instances patch gridwatch-ref --activation-policy=ALWAYS`.
4. Record the demo.
5. Export the evidence (what each one proves: `docs/evidence/README.md`):
   - `tools\gcp\export_evidence.ps1 -Freshness 30d`, then `$env:GRIDWATCH_EVIDENCE_DIR = 'final'; python tools/summarize_stream_evidence.py` (PowerShell)
   - `python tools/export_lake_evidence.py`
   - `python tools/export_warehouse_evidence.py`
   - `python tools/reconcile.py`
   - `python tools/check_numbers.py`
6. Teardown:
   - `tools\gcp\99_teardown.ps1 -DryRun`, then without `-DryRun`. This pauses the schedulers, stops Cloud SQL, pauses the Databricks stream, and suspends the Snowflake task and warehouse.
   - After the video is submitted: `-Delete -DryRun` lists what would go; then `-Delete` (it asks for `DELETE`).
   - Optional DROPs: the commented section of `models/snowflake/99_teardown.sql`.
