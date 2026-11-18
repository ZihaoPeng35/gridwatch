# GridWatch — project context for Claude Code

ADSP 31011 Cloud-Native Data Engineering (UChicago, Autumn 2026), final project of Team 5 "Jet2 Holiday".
This file is the handoff from the planning phase. Read it fully before doing anything in this repo.

## How to work with me (Edgar)

- Talk to me in Chinese. Write code, comments, commit messages and docs in English.
- I own the **real-time streaming** stage (see Team). Help me build it step by step. Explain *why* as well as *what*: I'm aiming for an AI-engineer career, so production patterns (idempotency, retries, containers, CI/CD, event-driven design) matter to me.
- Work in small, verifiable steps: write the code, write or extend a test, run it, show me the result.
- **Never spend money.** Ask me before creating any cloud resource (bucket, topic, Cloud Run job, Cloud SQL instance, Snowflake warehouse) and say what it costs on the free tier.
- Never put secrets in code, prompts or git. Use environment variables locally and Secret Manager in GCP.
- Never commit data files. `data/` is gitignored. NYISO raw files must not be redistributed.

## The project in one paragraph

Every day the 60 U.S. balancing authorities (BAs) reporting to EIA commit power plants against a **day-ahead demand forecast**. When weather makes that forecast miss, someone pays (real-time purchases, emergency actions, load shed). GridWatch measures when, where and in what weather day-ahead forecasts miss, what a miss costs, and flags misses live.

Business questions:
- **Q1 Where & when:** which BAs miss most, by season, hour and temperature regime, 2015–2026.
- **Q2 Why:** how much of a miss follows the weather forecast's own error (forecast vs. actual temperature).
- **Q3 Cost:** in New York, the day-ahead vs. real-time price gap during miss hours, by zone and node. **Trimmable**: Steve said to cut this first if time runs short.
- **Q4 Now:** live panel that compares real-time load to the day-ahead forecast and alerts when the error exceeds that BA's historical norm for similar weather.

## Status of requirements (all confirmed)

The proposal scored 10/10. TA Zach (Oct 31) agreed with the three points below and **Steve has since confirmed them**:

1. **Streaming path counts.** Polling NYISO every few minutes into Pub/Sub and processing it with Spark Structured Streaming is the same pattern as the course's CTA Train Tracker example.
2. **`Trigger.AvailableNow` counts.** On Databricks Free Edition, a checkpointed Structured Streaming job with `trigger(availableNow=True)`, scheduled every ~5 minutes, qualifies as the streaming component.
3. **Volume path counts too.** The ~63 GB / ~1 billion-row NYISO history meets "bigger than one computer".

Steve's proposal feedback: *"The one risk is scope … get the EIA-930 and NYISO streams landing end to end by Week 8 and treat Q3 (the nodal cost of misses) as the piece you can trim."*

## What the course grades (keep every design decision aligned to this)

- **Big data:** streaming (above) plus volume.
- **EDA:** shape, distributions, missing values, outliers, surprises.
- **Complex queries:** cross-source joins, aggregations, window functions, with the numbers checked.
- **End-to-end pipeline, ≥3 class tools, each with a clear job:** ingest, store, transform, query, serve.
- **Cloud-native:** runs in the cloud, not on a laptop. Raw data lands in **Cloud Storage**, there is an operational store in **Cloud SQL**, and a warehouse in **Snowflake**.
- **OLTP → OLAP:** normalized source to a dimensional model, a fact grain you can defend, **SCD2** where history matters, re-runnable (idempotent) loads.
- **Prove the numbers:** row counts and totals reconcile between source and warehouse.
- **Serve:** Streamlit on the warehouse, plus Claude over an MCP server.
- **Medallion:** Bronze → Silver → Gold on Databricks (Delta). Deploy with Docker + GitHub Actions.
- **Teamwork:** each member owns a stage and presents it.

**Final deliverable (200 pts), due Fri Dec 11, 11:59 PM CT:** GitHub link, a zip of materials (no data), and a ~15-minute recorded presentation (MP4 or Zoom) in which every member speaks.

**Week 8 check-in (10 pts):** slides plus a short in-class walkthrough. Its purpose is to check that the data model is proper and sufficient, and to show the pipeline running on a slice of data. The Canvas announcement says slides are due Tue Nov 17 and the presentation is Wed Nov 18, but the team believes the schedule may have shifted. **Confirm the date on Canvas.**

**Timeline approach: build fast, record, shut down.** Nothing has to keep running until Dec 11. The plan:

1. Build the pipeline in a few days to about two weeks.
2. Run the live stream long enough to show real streaming behavior and collect stream metrics.
3. Record the presentation and demo while everything is live.
4. Export the evidence, then shut down every cloud service.

What we hand in is the GitHub repo, the zip and the recorded video. Consequences:

- **Design for a short live window.** Don't design for weeks of unattended uptime. Reliability still matters: retries, idempotency and checkpoints.
- **Export the evidence before teardown.** The live services will be gone, so save stream metrics (rows per interval, lag), reconciliation results, dashboard screenshots and query outputs into `docs/evidence/`.
- **Keep everything re-deployable from the repo.** Infrastructure commands, DDL and job configs belong in the repo so the pipeline could be stood up again if anyone asks.

## Team and ownership

| Stage | Owner | Scope |
|---|---|---|
| 1. Real-time streaming | **Edgar Peng (me)** | Cloud Run pollers on Cloud Scheduler for the live feeds, Pub/Sub, stream landing in GCS + Databricks volume, Spark Structured Streaming with late/revised intervals, Docker + GitHub Actions for the pollers |
| 2. Historical batch & lakehouse | Lewen Shen | Backfill of full history (NYISO since 2005, EIA-930, Open-Meteo) to GCS, Databricks Bronze → Silver → Gold in Delta on ~1B rows, time zones/DST, dedup, EDA at scale |
| 3. Operational store & dimensional model | Wenyu Shi | Cloud SQL reference schema with SCD2, BA-to-weather mapping weighted by Census population, Snowflake star schema and loads, reconciliation |
| 4. Analytics & serving | Xuefei Zhong | Business metrics and complex SQL, Streamlit app, Claude over a Snowflake MCP server, findings storyline and demo |

The repo is shared. Do not refactor another stage's code without asking me. Agree on interfaces (paths, schemas, table names) and write them down in `docs/interfaces.md`.

## Data sources: verified facts (measured Oct 26, 2026 from Cloud Shell)

### EIA-930 Hourly Electric Grid Monitor
- **Bulk history (no key):** `https://www.eia.gov/electricity/gridmonitor/sixMonthFiles/EIA930_{BALANCE|INTERCHANGE|SUBREGION}_{YYYY}_{Jan_Jun|Jul_Dec}.csv`, starting 2015 Jul_Dec. 23 files per kind, **3.7 GB total**.
- **BALANCE columns (65)** start with `Balancing Authority, Data Date, Hour Number, Local Time at End of Hour, UTC Time at End of Hour, Demand Forecast (MW), Demand (MW), Net Generation (MW), Total Interchange (MW), Sum(Valid DIBAs) (MW), Demand (MW) (Imputed), Net Generation (MW) (Imputed), …`
- **Coverage:** 60 BAs in the 2026 Jul–Dec file; **53 report a day-ahead forecast**. ~12% of demand and forecast cells are blank. Raw values contain outliers; EIA also publishes imputed columns.
- **Live:** EIA API v2, route `electricity/rto/region-data`, `frequency=hourly`. Types include D (demand), DF (day-ahead forecast), NG, TI. Needs a **free API key** (not yet requested or tested). Max 5,000 rows per request; paginate with `offset`. Values are revised after first posting, so upsert.
- **Rights:** U.S. government, public domain. Cite "Source: U.S. Energy Information Administration".

### NYISO public market data (no account, no key)
- **Daily files** (Eastern-time date in the filename): `http://mis.nyiso.com/public/csv/{folder}/{YYYYMMDD}{suffix}.csv`

  | File | Folder / suffix | Yesterday's size | Header |
  |---|---|---|---|
  | 5-min actual load | `pal/` `pal` | 3,212 rows, 11 zones | `Time Stamp, Time Zone, Name, PTID, Load` |
  | 5-min RT LBMP, zones | `realtime/` `realtime_zone` | 4,380 rows, 15 zones | `Time Stamp, Name, PTID, LBMP ($/MWHr), Marginal Cost Losses ($/MWHr), Marginal Cost Congestion ($/MWHr)` |
  | 5-min RT LBMP, generators | `realtime/` `realtime_gen` | **218,416 rows, 14 MB, 748 nodes** | same as zones |
  | Day-ahead LBMP, zones | `damlbmp/` `damlbmp_zone` | 360 rows | same as zones |
  | Day-ahead load forecast | `isolf/` `isolf` | 144 rows, wide format | `Time Stamp, Capitl, Centrl, Dunwod, Genese, Hud Vl, Longil, Mhk Vl, Millwd, N.Y.C., North, West, NYISO` |

- **Monthly archives:** `…/csv/realtime/{YYYYMM}01realtime_gen_csv.zip` back to **2005-01**. **261 months, 12.0 GB zipped.** Sep 2026 is 80.1 MB zipped and 422.5 MB raw (×5.3), 6.58M rows. Full history is estimated at ~63 GB raw and ~0.99B rows. Only the last ~7 days exist as daily CSVs; older data is in the monthly zips.
- **Measured cadence (15-minute watch):**
  - `pal` gains a new 5-minute interval every **3–5 minutes**, posted **~15–20 minutes behind real time**.
  - Today's `realtime_zone` file updated about every 15 minutes and contained **intervals ahead of the current time** (probably RTC look-ahead/advisory prices) that are later revised.
  - **Design consequence:** key on `(node/zone, interval)` and **MERGE/upsert**. Never treat a row as final just because we saw it. Keep a "first seen / last updated / is_final" notion.
- **Quirks:**
  - Use `America/New_York` to build file dates. Cloud Shell and Cloud Run run in UTC, and a UTC "today" breaks after 8 PM ET.
  - A normal day had 292 timestamps, not 288; check for duplicates and extras.
  - DST ends Sun Nov 1, 2026: expect a repeated 1 AM hour.
  - gridstatus notes NYISO congestion has the opposite sign from the LMP = energy + congestion + loss convention.
  - Newer daily files may move to OASIS postings. If a path 404s, check the `gridstatus` NYISO source for current URLs.
- **Rights:** publicly posted. NYISO's legal notice grants no license, so use it academically with attribution and **don't redistribute raw files**.

### Weather
- **Open-Meteo** (no key; free tier is non-commercial; limits are <600 calls/min, <5,000/hour, <10,000/day; CC BY 4.0, attribution required):
  - ERA5 actuals: `https://archive-api.open-meteo.com/v1/archive` with `models=era5`. NYC 2025 hourly returned 8,760 hours with 0 nulls.
  - Archived forecasts: `https://historical-forecast-api.open-meteo.com/v1/forecast` and `https://previous-runs-api.open-meteo.com/v1/forecast` (e.g. `temperature_2m_previous_day1`, `models=gfs_seamless`). **Both return data from 2021 on.**
- **NWS live observations:** `https://api.weather.gov/stations/{ICAO}/observations/latest`. A descriptive User-Agent header is required; use a generic project name, not a personal email. Public domain.
- **Census city population estimates** (census.gov CSV, ~20,000 places) are used to weight each BA's weather points. Owned by stage 3.

## Agreed architecture

```
Cloud Scheduler ──> Cloud Run jobs (pollers, Docker)
                       │  fetch → validate → write raw file (idempotent name)
                       ├──> GCS  gs://<bucket>/bronze/raw/{source}/{date}/...     (course requirement: raw lands in Cloud Storage)
                       ├──> Databricks Unity Catalog Volume /Volumes/<cat>/<schema>/landing/{source}/...   (via Files API; Zach's suggestion)
                       └──> Pub/Sub topic gridwatch-{source} (one message per fetched batch/record; event stream + monitoring)

Databricks (Free Edition, serverless)
  Auto Loader (cloudFiles) on the Volume
  → Structured Streaming, trigger(availableNow=True), checkpointed, job scheduled every ~5 min
  → foreachBatch MERGE into Silver Delta (dedupe + revisions) → Gold Delta (hourly forecast error, rolling windows)
  → load Gold into Snowflake

Cloud SQL (PostgreSQL, smallest shared-core instance)  reference data + SCD2: BAs, NYISO zones/nodes, weather points, BA↔weather mapping
Snowflake  star schema, facts at BA × hour and price node × 5-min interval  →  Streamlit + Claude via Snowflake MCP
```

Open decision for stage 1: whether the poller writes to GCS, the Volume and Pub/Sub itself, or publishes to Pub/Sub and lets a Pub/Sub Cloud Storage subscription land the GCS files. Prefer the simplest design that keeps all three and stays idempotent. Propose it to me before building.

## Platform constraints and gotchas

- **Databricks Free Edition:**
  - Serverless only. **Only `AvailableNow` and `Once` triggers**; ProcessingTime and Continuous fail (`INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED`). Always set the trigger explicitly.
  - **Outbound internet is restricted** to a few trusted domains, so pollers must run on GCP, not in Databricks.
  - **Still to verify:** that a personal access token works for Files API uploads from Cloud Run, and that the storage quota fits the full history (~1B rows as Delta, roughly 10–15 GB).
- **GCP free trial:**
  - **Never upgrade to a billing account** (instructor rule).
  - Set a budget alert. Stop idle resources.
  - Cloud SQL: smallest shared-core tier (`db-f1-micro`). Stop with `gcloud sql instances patch <inst> --activation-policy=NEVER`, start with `ALWAYS`.
  - Cloud Scheduler has a small free-job allowance per billing account, so prefer one scheduler job per cadence.
- **Snowflake:**
  - 30-day trials, no course accounts. Since we finish and record early, one fresh project trial should cover the whole build. Note its expiry date in `docs/interfaces.md`.
  - Keep all DDL and load scripts in the repo anyway, so a new account can be rebuilt in about an hour if a trial or its credits run out.
  - Read the account, user and password from env or secrets.
  - Use an XSMALL warehouse with `AUTO_SUSPEND=60`.
- **Course rule:** you may use Claude freely, but we own every line. Never paste secrets into a prompt.

## Immediate plan for stage 1 (target: EIA-930 and NYISO streams landing end to end)

1. **Repo skeleton:**
   - Folders: `ingest/` (pollers), `streaming/` (Databricks), `batch/`, `models/` (SQL/DDL), `app/`, `docs/`, `tests/`, `tools/`.
   - `pyproject.toml`, `.gitignore` (incl. `data/`, `.env`), `Makefile` or `justfile`.
   - GitHub Actions running lint (ruff) and pytest on every push.
2. **NYISO poller:**
   - Fetch today's `pal`, `realtime_zone` and `realtime_gen` (plus daily `damlbmp_zone` and `isolf`) using ET dates.
   - Parse, add `fetched_at` and `source_file`, and write raw plus a normalized JSONL/Parquet batch with an idempotent name.
   - Retries with backoff, honoring 429/Retry-After.
   - Unit tests on fixture CSVs: header drift, look-ahead rows, DST.
3. **EIA-930 poller:**
   - API v2 `region-data`, the last N hours for all BAs, paginated.
   - Key from Secret Manager (env locally).
   - Same landing pattern.
4. **Containerize and deploy:**
   - Dockerfile, then a Cloud Run job.
   - Cloud Scheduler every 5 min for NYISO and hourly for EIA.
   - Create the GCS bucket, Pub/Sub topics and Volume upload. Ask me before each resource.
5. **Structured Streaming job on Databricks:**
   - Auto Loader with an explicit schema.
   - Watermark and dedup on `(entity, interval)`.
   - `foreachBatch` MERGE into Silver.
   - `availableNow=True`, scheduled every ~5 min.
6. **Observability:**
   - Per-run row counts, the latest interval seen, and lag vs. wall clock, written to a small metrics table.
   - These feed stage 3's reconciliation and the live panel.
7. **Later:**
   - Live weather (Open-Meteo forecast refresh + NWS obs).
   - Week 8 check-in slides with stream screenshots and measured counts.
8. **Record and tear down (after the whole team's pipeline works end to end):**
   - Record the demo while the stream is live.
   - Export the evidence to `docs/evidence/`.
   - Run a teardown script (`tools/teardown.sh`) that pauses or deletes the Cloud Scheduler jobs, Cloud Run jobs, Pub/Sub topics and subscriptions, Cloud SQL and the GCS bucket, and suspends the Snowflake warehouses.
   - Have me confirm before anything is deleted, then check the GCP billing page shows nothing still running.

## Files from the planning phase

- `GridWatch_Proposal.pdf`: submitted proposal, 10/10.
- `GridWatch_验证报告与教授问题.pdf`: verification log (Chinese) and the questions sent to the TA.
- `tools/validate_sources.py`: endpoint and size checks used for the numbers above. It runs from Cloud Shell; `--quick` takes ~2 min, the full run ~20 min. NYISO dates use ET.
- `GridWatch_Intro.pptx`: 3-slide project intro deck.
