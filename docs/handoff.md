# Hand-off: the last ~20 % (status Nov 29)

The pipeline is built and running end to end, and the hand-off items below are **done** (built
Nov 29 by stage 1). What is left for each member is to rehearse their part and record. Ask in the
team chat before changing anything under `ingest/`, `lake/`, `streaming/`, `batch/` or
`models/`; those parts are live.

## What each member does now

1. Read your section of the speaker scripts: `docs/checkin/final/GridWatch_Final_scripts.md`
   (local, not in git; ask Edgar for the file, or run `python tools/build_final_deck.py`). The
   same text is in each slide's speaker notes in `docs/checkin/final/GridWatch_Final.pptx`.
2. Check every number on your slides against the file it came from (table below). The deck
   reads them from `docs/evidence/`, so a wrong number means wrong evidence, not a typo.
3. Rehearse once with a timer. The scripts are short and in plain English on purpose (none of
   us is a native speaker), timed at 120 words per minute: Edgar ~3.2 min (slides 1–6) plus a
   30 s live view of the pipeline, Lewen ~2.0 min (7–9), Wenyu ~2.3 min (10–13), Xuefei ~2.3
   min (14–18) plus a ~2 min demo in slide 17. Total ~12.5 min, which leaves 2–3 min of slack
   inside the ~15 minutes.
4. Join one full dry run before Dec 5.

| Slides | Speaker | Numbers come from |
|---|---|---|
| 1–6 | Edgar (problem, sources, architecture, streaming) | `docs/evidence/final/stream_summary.json`, `lake/summary.json`, `lake/revisions.json`, `eda/eda.json` (look-ahead revisions) |
| 7–9 | Lewen (lakehouse, EDA) | `lake/summary.json`, `eda/eda.json`, `lake/cross_source.json` |
| 10–13 | Wenyu (model, SCD2, queries, proof) | `warehouse/tables.json`, `warehouse/loads.json`, `warehouse/summary.json` (query times), `reconciliation/`, `numbers/`, `scd2/`, `cloudsql/`, `warehouse/queries/list_bas.csv` |
| 14–18 | Xuefei (Q1–Q4, demo, conclusions) | `warehouse/queries/q1_*.csv`, `q2_*.csv`, `q3_zone_cost.csv`, `q4_live.csv` |

## Read first (15 min)

- `README.md`: the architecture diagram and the re-deploy order.
- `docs/interfaces.md`: the contracts. Every table and column name you will query is there.
- `docs/plan.md`: scope decisions and incidents. Data is scoped for the demo, not complete: EIA
  from 2015, NYISO nodal prices from 2024, station temperatures (NOAA ISD) from 2015, forecast
  and ERA5 temperatures from 2023-07.
- `docs/evidence/README.md`: what each evidence folder proves.

## Access

| What | How |
|---|---|
| Streamlit app | Snowsight → Projects → Streamlit → `GRIDWATCH_APP` (ask Edgar for a Snowflake user with role `GRIDWATCH_RO`) |
| Demo mode, no account needed | `GRIDWATCH_DEMO=1 .venv/Scripts/python -m streamlit run app/streamlit_app.py` |
| Claude over MCP | `app/README.md`. The server is read-only and allows one SELECT on `GRIDWATCH.DW/OPS` |
| Databricks tables | `workspace.gridwatch_{bronze,silver,gold,ops}`. Edgar runs queries with `tools/dbsql.py` |

## The items, and where each one landed

| # | Item | Done as |
|---|---|---|
| 1 | Final deck and speaker scripts | `tools/build_final_deck.py` → `docs/checkin/final/` (18 slides + 6 appendix, notes, plain-English scripts with timings; the slides follow the six rubric criteria). Numbers are read from `docs/evidence/`, never typed. |
| 2 | Findings storyline Q1–Q4 | Slides 14–17, and the conclusions on slide 18 |
| 3 | Streamlit polish | Units (°F), readable legends, chart titles, a computed key finding per section, About page with pipeline, team, "how the numbers are proved" and a data dictionary from `app/dw_schema.py`. Deployed to Streamlit in Snowflake Nov 29. |
| 4 | EDA write-up | Slides 8–9: the error distribution, blank cells per year, outliers, dq_suspect BAs, and a table of each surprise and the design decision it drove |
| 5 | Data model, queries and reconciliation story | Slides 10–13 (slide 12: one real query and why the queries are fast) |
| 6 | Optional: architecture diagram, data dictionary | Slide 3 (native shapes, stage colours); the About page. The NWS poller was not built (it needs a new Scheduler job; not worth it for the demo). |

## Findings (data to Nov 26; the deck recomputes them from the evidence)

- **Q1 size:** the big ISOs miss least (ISO-NE median abs % error 1.7 %, ERCOT 1.8 %, MISO 2.5 %);
  small BAs miss most (OVEC 14.3 %, SPA 10.9 %, WALC 6.9 %). The median BA-hour misses by 2.9 %.
- **Q1 temperature:** every season has a U-shape. Mild weather (35–65 °F) is easiest; in summer
  hours at 90 °F or more miss by 3.2 % vs 2.4 % at 50–65 °F; in winter below 20 °F, 3.3 % vs 2.6 %.
- **Q1 hour:** the worst hour is the afternoon ramp: summer 6 pm, winter 2 pm local.
- **Q1 New York:** every zone but NYC misses more than the NYISO system as a whole (MAPE 2.8 %),
  because zone errors partly cancel in the sum. Mohawk Valley is worst at 13.1 % (4.6×).
- **Q2:** from a 0–1 °F to a 10 °F-or-more temperature-forecast miss, mean load error goes from
  4.33 % to 5.78 % (1.33×) and p90 from 9.95 % to 13.4 %. Per BA the R² of |load miss| on
  |temperature miss| is tiny (median 0.2 %, highest NEVP 3.4 %): the weather forecast's miss
  explains little of an ordinary hour and drives the tail. In 65 % of BAs, miss hours carry
  larger temperature errors (median lift 1.06; AECI 1.29, SC 1.22, DUK 1.20).
- **Q3 (NYC):** real-time prices run $6.64/MWh above day-ahead in miss hours and $0.61 below in
  normal hours. Cost proxy (|error MW| × |price gap|): about $10,800 per miss hour vs $1,500 per
  normal hour (7×). Miss hours are 10 % of zone-hours and carry 36 % of the cost proxy.
- **Q4:** two tiers. Elevated: above the p90 norm for the same month, hour and temperature
  regime. Alert: 1.5× the norm or more (`ALERT_RATIO` in `app/queries.py`).
- **Check:** every number in the deck has an "SQL behind this" query in the app or a file in
  `docs/evidence/`. All Q1–Q4 results were recomputed on Databricks Gold with independent Spark
  SQL: 66/66 match (`tools/check_numbers.py`). Re-run it after any SQL change.

## Reconciliation story (slide 10)

The latest result is **159/159 checks passed** after the final history load
(`docs/evidence/reconciliation/reconciliation_20261126.*`). The bugs it caught:

1. A mid-hour Gold window created 2,282 duplicate keys.
2. An RT filter read 5 minutes past the window end and created partial hours.
3. Alerts that Gold had cleared stayed in Snowflake, because exports carry only rows that exist.
4. A PRIMARY KEY made `LOCAL_HOUR` NOT NULL and rejected the norm's fallback rows.

Each one now has a fix and a guard. `docs/interfaces.md` ("Exports") explains how revisions are
reconciled.

## Recording day (Dec 5) checklist

1. **Databricks is paused** (since Nov 29) to save the Free Edition quota. The day before, run the one catch-up run; 2–3 h before recording, unpause. Both commands are in `docs/plan.md` ("Incident: Databricks Free Edition usage limit"). Avoid ad-hoc SQL-warehouse queries on recording day. During the demo, the GCP console, the Databricks Jobs page, the Q4 panel and the Data checks page (stream micro-batches) cost no Databricks compute except the job runs themselves.
2. Sign in to gcloud if needed (`gcloud auth login`; the scripts stop early when it has expired). Then run `tools\gcp\status.ps1`: all schedulers ENABLED, 0 failed executions.
3. Set the Snowflake task to every 15 minutes:
   ```
   python -m models.snowflake.deploy apply --files 05 --var "TASK_SCHEDULE=15 MINUTE"
   ```
   Then run `ALTER TASK GRIDWATCH.OPS.LOAD_ALL_TASK RESUME`.
4. Start Cloud SQL: `gcloud sql instances patch gridwatch-ref --activation-policy=ALWAYS`.
5. Fresh screenshots for slide 17: run the app locally against Snowflake
   (`SNOWFLAKE_CONNECTION=gridwatch_ro`, port 8517), then `python tools/app_screenshots.py`
   (needs `pip install playwright`; it uses the installed Chrome).
6. Record the demo (run sheet at the end of the scripts file). Share only the app windows, full screen: the
   recording must not show keys, browser address bars, account URLs or the GCP project ID.
7. Export the evidence (what each one proves: `docs/evidence/README.md`):
   - `tools\gcp\export_evidence.ps1 -Freshness 30d`, then `$env:GRIDWATCH_EVIDENCE_DIR = 'final'; python tools/summarize_stream_evidence.py` (PowerShell)
   - `python tools/export_lake_evidence.py`
   - `python tools/export_warehouse_evidence.py`
   - `python tools/reconcile.py`
   - `python tools/check_numbers.py`
8. Rebuild the deck from the new evidence and export it: `python tools/build_final_deck.py`, then
   `tools\export_deck.ps1 docs\checkin\final\GridWatch_Final.pptx data\deck\final_png`. Commit
   the evidence, then `tools\package_submission.ps1` builds the zip (repo at HEAD + deck, PDF,
   scripts; no data).
9. Teardown:
   - `tools\gcp\99_teardown.ps1 -DryRun`, then without `-DryRun`. This pauses the schedulers, stops Cloud SQL, pauses the Databricks stream, and suspends the Snowflake task and warehouse.
   - After the video is submitted: `-Delete -DryRun` lists what would go; then `-Delete` (it asks for `DELETE`).
   - Optional DROPs: the commented section of `models/snowflake/99_teardown.sql`.
