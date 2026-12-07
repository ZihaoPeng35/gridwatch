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
3. Rehearse with a timer. The scripts are short and in plain English on purpose (none of us
   is a native speaker), timed at 120 words per minute: Edgar ~4.3 min (slides 1–7, with the
   60 s pipeline demo), Lewen ~2.0 min (8–10), Wenyu ~2.3 min (11–14), Xuefei ~4.2 min (15–20,
   with the 2 min app and Claude demo). Total ~12.8 min, which leaves 2 min of slack inside
   the ~15 minutes.
4. Record your own part from the frozen deck (the recording plan at the end).

| Slides | Speaker | Numbers come from |
|---|---|---|
| 1–7 | Edgar (problem, sources, architecture, streaming, pipeline demo) | `docs/evidence/final/stream_summary.json`, `lake/summary.json`, `lake/revisions.json`, `eda/eda.json` (look-ahead revisions) |
| 8–10 | Lewen (lakehouse, EDA) | `lake/summary.json`, `eda/eda.json`, `lake/cross_source.json` |
| 11–14 | Wenyu (model, SCD2, queries, proof) | `warehouse/tables.json`, `warehouse/loads.json`, `warehouse/summary.json` (query times), `reconciliation/`, `numbers/`, `scd2/`, `cloudsql/`, `warehouse/queries/list_bas.csv` |
| 15–20 | Xuefei (Q1–Q4, app demo, conclusions) | `warehouse/queries/q1_*.csv`, `q2_*.csv`, `q3_zone_cost.csv`, `q4_live.csv` |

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
| 1 | Final deck and speaker scripts | `tools/build_final_deck.py` → `docs/checkin/final/` (20 slides + 6 appendix, notes, plain-English scripts with timings; the slides follow the six rubric criteria; two demo slides embed pre-recorded videos). Numbers are read from `docs/evidence/`, never typed. |
| 2 | Findings storyline Q1–Q4 | Slides 15–19, and the conclusions on slide 20 |
| 3 | Streamlit polish | Units (°F), readable legends, chart titles, a computed key finding per section, About page with pipeline, team, "how the numbers are proved" and a data dictionary from `app/dw_schema.py`. Deployed to Streamlit in Snowflake Nov 29. |
| 4 | EDA write-up | Slides 9–10: the error distribution, blank cells per year, outliers, dq_suspect BAs, and a table of each surprise and the design decision it drove |
| 5 | Data model, queries and reconciliation story | Slides 11–14 (slide 13: one real query and why the queries are fast) |
| 6 | Optional: architecture diagram, data dictionary | Slide 4 (native shapes, stage colours); the About page. The NWS poller was not built (it needs a new Scheduler job; not worth it for the demo). |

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
- **Q4:** two tiers. Elevated: above the p90 norm for the same month and local hour. Alert:
  1.5× the norm or more (`ALERT_RATIO` in `app/queries.py`). Live hours have no temperature yet
  (no live weather feed was built), so their norm covers all weather; say so if asked.
- **Check:** every number in the deck has an "SQL behind this" query in the app or a file in
  `docs/evidence/`. All Q1–Q4 results were recomputed on Databricks Gold with independent Spark
  SQL: 66/66 match (`tools/check_numbers.py`). Re-run it after any SQL change.

## Reconciliation story (slide 14)

The latest result is **159/159 checks passed** after the final history load
(`docs/evidence/reconciliation/reconciliation_20261126.*`). The bugs it caught:

1. A mid-hour Gold window created 2,282 duplicate keys.
2. An RT filter read 5 minutes past the window end and created partial hours.
3. Alerts that Gold had cleared stayed in Snowflake, because exports carry only rows that exist. Since Dec 7 the warehouse deletes them over the run's whole alert window (`window_start` in the manifest), not just between the alert hours still standing.
4. A PRIMARY KEY made `LOCAL_HOUR` NOT NULL and rejected the norm's fallback rows.

Each one now has a fix and a guard. `docs/interfaces.md` ("Exports") explains how revisions are
reconciled.

## Recording plan: each member records their own part

The live services are needed only once, on Dec 1, to freeze the deck and record the two demos.
After that nobody needs a cloud account to record. Details and commands (in Chinese):
`docs/checkin/final/GridWatch_演讲指南.md`; the run sheet is at the end of the scripts file.

**Dec 1 (Edgar): freeze the deck and record the demos**

1. Sign in to gcloud (`gcloud auth login`); `tools\gcp\status.ps1` shows every scheduler
   ENABLED.
2. Databricks catch-up run, then switch the stream on (commands in `docs/plan.md`, "Incident:
   Databricks Free Edition usage limit"). Set the Snowflake task to every 15 minutes:
   `python -m models.snowflake.deploy apply --files 05 --var "TASK_SCHEDULE=15 MINUTE"`, then
   `ALTER TASK GRIDWATCH.OPS.LOAD_ALL_TASK RESUME;` in Snowsight.
3. Once the Q4 panel's data age is under an hour, record the two silent demo videos in 16:9
   (set the screen to 2560×1440 first), browser full screen (no address bar, account or project
   ID on screen), following the shot lists on the demo slides:
   `data\deck\demos\pipeline_demo.mp4` (~60 s: the Cloud Run and Databricks run lists, then
   the app's Pipeline status page) and `data\deck\demos\app_demo.mp4` (~2 min).
   The Claude question: "Which balancing authorities or NYISO zones raised live alerts in the
   last 24 hours, and how far above their norm were they?"
4. Retake the Q4 screenshot for its slide while the data is live: run the app locally
   (`$env:SNOWFLAKE_CONNECTION = 'gridwatch_ro'`, then
   `.venv\Scripts\python.exe -m streamlit run app/streamlit_app.py --server.port 8517`) and, in
   a second terminal, `.venv\Scripts\python.exe tools\app_screenshots.py "Q4 Live panel"`
   (Playwright comes with `pip install -e ".[deck]"`).
5. `tools\freeze_deck.ps1`: exports all the evidence (stream, lake, warehouse, reconciliation,
   numbers check), builds the deck and the scripts with the demo videos embedded, sets them to
   play when their slide appears, and exports the PDF. Commit `docs/evidence/`.
6. **Changed Dec 5: no teardown.** The professor wants the pipeline to keep running, so switch
   to the interim cadence instead (Databricks and the Snowflake loads hourly; commands in
   `docs/design/live-stream-on-gcp.md`, "Interim"). The move to Cloud Run was dropped on Dec 7:
   the Databricks stream stays on until after the submission.
7. Send the frozen `GridWatch_Final.pptx` to everyone. Nobody rebuilds it after this.

**Dec 2–4 (everyone): record your part**

- PowerPoint → Record → From current slide, starting on your first slide: Edgar 1, Lewen 8,
  Wenyu 11, Xuefei 15. On a demo slide the video starts by itself; speak over it at the time
  marks and move on only when it ends. A slide can be re-recorded on its own.
- In a copy, delete the other speakers' slides, then File → Export → Create a Video (1080p, use
  recorded timings and narrations). Same settings for everyone: slide show full screen, camera
  on or off for all, a quiet room, 1–2 s of silence at the start and the end.

**Dec 5: edit and submit**

1. Join the four videos in order (Clipchamp), cut at each speaker's first slide, trim the
   silence, even out the volume, export one 1080p MP4. Watch it once: about 15 minutes, clear
   audio, nothing private on screen.
2. `tools\package_submission.ps1` builds the zip (repo at HEAD + deck, PDF, scripts; no data).
3. Submit on Canvas: the GitHub link (text box), the zip and the MP4.
4. After the submission is confirmed: `tools\gcp\99_teardown.ps1 -Delete -DryRun`, then
   `-Delete` (it asks for `DELETE`); optional DROPs in `models/snowflake/99_teardown.sql`. Then
   check the GCP billing page.
