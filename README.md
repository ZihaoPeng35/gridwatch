# GridWatch

When, where and in what weather do U.S. day-ahead electricity demand forecasts miss? What does a
miss cost? And can we flag misses live?

**Who has the problem.** Day-ahead planners and reliability engineers at the 60 U.S. balancing
authorities (BAs), and New York market participants who buy power a day ahead. Every day they
commit power plants against a day-ahead demand forecast. A miss high wastes committed plants; a
miss low forces real-time purchases, emergency actions or load shed.

**What a good answer changes.** Planners know where, when and in what weather to hold extra
reserve, see an unusual miss while the day is running, and know where a better forecast pays.

| Question | Where it is answered |
|---|---|
| Q1 Where & when: which BAs miss most, by season, hour and temperature regime, 2015–2026 | app page "Q1 Where & when", `app/sql/q1_*.sql` |
| Q2 Why: how much of a miss follows the weather forecast's own error | "Q2 Why", `app/sql/q2_*.sql` |
| Q3 Cost: in New York, the day-ahead vs real-time price gap and its cost in miss hours | "Q3 Cost", `app/sql/q3_*.sql` |
| Q4 Now: a live panel that alerts when the error beats that BA's norm for the same month and hour (weather-matched live norms need a live weather feed, the next step) | "Q4 Live panel", `app/sql/q4_*.sql` |

This is the final project of Team 5 "Jet2 Holiday" for ADSP 31011 Cloud-Native Data Engineering
(UChicago, Autumn 2026).
- Project context and rules: [`CLAUDE.md`](CLAUDE.md)
- Binding stage contracts (paths, schemas, time conventions): [`docs/interfaces.md`](docs/interfaces.md)
- Plan and scope: [`docs/plan.md`](docs/plan.md)

## Architecture

```
                 Cloud Scheduler (UTC)
   */5  nyiso-poller ─┐   :20 eia-poller ─┐   2/5 volume-sync ─┐
                      ▼                   ▼                    ▼
  NYISO CSVs ──► Cloud Run jobs (Docker image, gridwatch-poller SA) ◄── EIA API v2 (key in Secret Manager)
                      │ content-hash names, create-only writes, retries
                      ├──► GCS  gs://<project>-landing/bronze/{raw,normalized}/...      raw lands in Cloud Storage
                      └──► Pub/Sub gridwatch-{nyiso,eia}  "file landed" events
                                 │ pull + ack after copy (at-least-once, idempotent effect)
                                 ▼
               volume-sync (Cloud Run) ──Files API──► Databricks Volume /Volumes/workspace/gridwatch_bronze/landing
                      ▲  hourly reconcile (GCS vs Volume listing), history + reference too
                      │
  backfill (Cloud Run, sharded tasks): NYISO monthly zips, EIA-930 bulk, Open-Meteo ──► GCS bronze/history

  Databricks Free Edition (serverless, Asset Bundle databricks.yml)
    gridwatch-stream (every 15 min): Auto Loader availableNow ─► Bronze Delta (every sighting)
        ─► foreachBatch MERGE into Silver (latest version wins, revision_count, is_final)
        ─► Gold window (ba_hour, nyiso_zone_hour, node_price_hour) + Q4 live_alerts
        ─► Parquet exports + manifests in the Volume ─► volume-sync ─► GCS exports/
    gridwatch-batch (manual): history Bronze ─► Silver ─► Gold (same SQL, lake/gold.py) + EDA

  Cloud SQL PostgreSQL gridwatch-ref: reference data with SCD2 (BAs, NYISO zones, price nodes,
    weather points, Census-population BA↔weather weights) ─► CSV export ─► GCS reference/

  Snowflake GRIDWATCH: COPY from the GCS stage ─► STAGE ─► MERGE into the DW star
    (FACT_BA_HOUR, FACT_NYISO_ZONE_HOUR, …, SCD2 dims) ─► reconciliation vs export manifests
    ─► Streamlit in Snowflake (Q1–Q4) + Claude over an MCP server (read-only role)
```

## Layout

| Folder | Contents |
|---|---|
| `ingest/` | Pollers (NYISO, EIA-930), history backfill, landing sinks (local, GCS, Databricks Volume), volume-sync |
| `lake/` | Shared lakehouse contracts as code (Silver/Gold specs, the MERGE) and the Gold SQL |
| `streaming/` | Databricks live job (Auto Loader → Silver → Gold → exports) |
| `batch/` | Databricks history job (Bronze → Silver → Gold) and EDA at scale |
| `models/` | Reference data build, Cloud SQL DDL + SCD2 functions, Snowflake DDL, loads, tasks |
| `app/` | Streamlit app (Snowflake or local), analysis SQL for Q1–Q4, MCP server |
| `tools/` | Deploy, status, evidence, teardown scripts (`tools/gcp/` numbered in deploy order) |
| `docs/` | Interfaces, data model, design notes, plan; `evidence/` holds exported run metrics |
| `tests/` | pytest; synthetic fixtures only (no NYISO raw data in git) |

## Re-deploy from scratch

Prerequisites: gcloud (logged in), the Databricks CLI (a profile for a Free Edition workspace),
the Snowflake CLI, and Python 3.11. Copy `tools/gcp/config.local.example.ps1` to
`config.local.ps1` and fill it in. That file is gitignored.

| # | Command (PowerShell, repo root) | Creates |
|---|---|---|
| 1 | `tools\gcp\01_project.ps1` | Project on the trial billing account, APIs |
| 2 | `tools\gcp\02_resources.ps1` | Landing bucket, Pub/Sub topics, service accounts, Artifact Registry |
| 3 | `tools\gcp\set_eia_key.ps1` | EIA API key in Secret Manager (typed in, hidden) |
| 4 | `tools\gcp\03_deploy.ps1`, then `04_deploy_eia.ps1` | Image build; NYISO and EIA pollers with schedules |
| 5 | `tools\gcp\08_databricks_token.ps1`, then `09_volume_sync.ps1 -Backfill` | Databricks token in Secret Manager; volume-sync job and schedule |
| 6 | `tools\gcp\10_backfill_all.ps1` | History backfill at demo scope |
| 7 | `tools\gcp\05_cloudsql.ps1`, then `12_load_reference.ps1` | Cloud SQL `gridwatch-ref`; SCD2 seed and CSV export |
| 8 | `databricks bundle deploy -p <profile> --var stream_pause=UNPAUSED` | Databricks jobs (stream on a schedule, batch on demand) |
| 9 | `models/snowflake/README.md` | Snowflake bootstrap, key-pair users, DDL, storage integration, load tasks |
| 10 | `tools\gcp\11_github_deploy.ps1` | Workload Identity Federation for the GitHub Actions deploy |

## Operations

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File tools\gcp\status.ps1        # health, last 24 h
.venv\Scripts\python.exe tools\dbsql.py "SELECT * FROM workspace.gridwatch_ops.stream_batches ORDER BY processed_utc DESC LIMIT 20"
powershell -NoProfile -ExecutionPolicy Bypass -File tools\gcp\export_evidence.ps1   # before teardown
powershell -NoProfile -ExecutionPolicy Bypass -File tools\gcp\99_teardown.ps1 -DryRun          # what pausing changes
powershell -NoProfile -ExecutionPolicy Bypass -File tools\gcp\99_teardown.ps1                  # pause GCP, Databricks, Snowflake
powershell -NoProfile -ExecutionPolicy Bypass -File tools\gcp\99_teardown.ps1 -Delete -DryRun  # list what -Delete removes
```

## Proving the numbers

Three checks, each with its output in [`docs/evidence/`](docs/evidence/README.md):

| Check | Question it answers | Command | Last result |
|---|---|---|---|
| Reconciliation | Did every row Databricks exported reach Snowflake unchanged (rows, key range, sums, revisions)? | `python tools/reconcile.py` | 159/159 (Nov 26) |
| Numbers check | Do the Q1–Q4 answers agree when recomputed on Databricks Gold with independent Spark SQL? | `python tools/check_numbers.py` | 66/66 (Nov 26) |
| Key and SCD2 checks | One row per key, one current or latest version per BA, no fact without a dimension? | app page "Data checks", `app/sql/checks/key_uniqueness.sql` | 11/11 (`docs/evidence/warehouse/queries/`) |

Before teardown, also export the query outputs and lake counts:
`python tools/export_warehouse_evidence.py` and `python tools/export_lake_evidence.py`.

CI (`.github/workflows/ci.yml`) runs ruff and pytest on every push. After CI passes on `main`,
`deploy.yml` builds the image with Cloud Build and points every Cloud Run job at it.

## Final deliverables

The deck and the speaker scripts are generated from `docs/evidence/`, so re-exporting the
evidence and rebuilding updates every number. They stay local (`docs/checkin/` is gitignored).
Two demo slides embed silent screen recordings from `data/deck/demos/` (`pipeline_demo.mp4`,
`app_demo.mp4`); each member records their own part and speaks over them (`docs/handoff.md`).

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File tools\freeze_deck.ps1              # all evidence + deck + PDF (the freeze)
powershell -NoProfile -ExecutionPolicy Bypass -File tools\freeze_deck.ps1 -SkipEvidence  # deck + PDF only
.venv\Scripts\python.exe tools\app_screenshots.py      # app screenshots (local app on port 8517; pip install -e ".[deck]")
powershell -NoProfile -ExecutionPolicy Bypass -File tools\package_submission.ps1   # zip: repo at HEAD + deck, no data
```

`freeze_deck.ps1` runs `tools/build_final_deck.py`, `tools/deck_autoplay.ps1` (the demo videos
play when their slide appears) and `tools/export_deck.ps1` (PDF and slide images).

## Quick start (local)

```bash
python -m venv .venv
.venv/Scripts/pip install -e ".[dev,ref,snowflake,app]"
.venv/Scripts/python -m pytest
.venv/Scripts/python -m ingest.nyiso_poller --sink local:data/landing   # lands into data/ (gitignored)
```

## Data sources and attribution

**No data is in this repository or in the submission zip** (`data/` is gitignored, and NYISO raw
files must not be redistributed). Everything is fetched from the public sources below: the
pollers for the live feeds, and the backfill job (`tools\gcp\10_backfill_all.ps1`) for history,
both into Cloud Storage. Reference data is built by `models/reference/`.

| Source | What we use | Where it comes from | How we get it | Rights |
|---|---|---|---|---|
| U.S. Energy Information Administration, Hourly Electric Grid Monitor (EIA-930) | Demand and day-ahead forecast per BA, hourly, 2015-07 → | Bulk: `https://www.eia.gov/electricity/gridmonitor/sixMonthFiles/`; live: `https://api.eia.gov/v2/electricity/rto/region-data/` | Backfill of the half-year BALANCE files; hourly poller on the API (free key in Secret Manager), re-reading 48 h | Public domain. "Source: U.S. Energy Information Administration" |
| NYISO public market data | 5-min load (`pal`), real-time and day-ahead LBMP (zones, generator nodes), day-ahead load forecast (`isolf`) | `http://mis.nyiso.com/public/csv/{folder}/{YYYYMMDD}{suffix}.csv` and the monthly zips | 5-min poller on the daily files; backfill from the monthly zips (nodal prices 2024 → loaded; the full history since 2005 is ~12 GB zipped, ~1 B rows) | Publicly posted, no license: academic use with attribution; raw files are not redistributed |
| NOAA NCEI Integrated Surface Database (ISD-Lite) | Hourly station temperature at 120 weather points, 2015 → | `https://noaa-isd-pds.s3.amazonaws.com/isd-lite/` | Backfill | Public domain |
| Open-Meteo | ERA5 actual and archived GFS day-ahead forecast temperature, 2023-07 → | `https://archive-api.open-meteo.com/v1/archive`, `https://previous-runs-api.open-meteo.com/v1/forecast` | Backfill under the free per-IP quota | CC BY 4.0, attribution required |
| U.S. Census Bureau | City population estimates and the place Gazetteer, for the BA weather weights | `https://www2.census.gov/programs-surveys/popest/datasets/`, `https://www2.census.gov/geo/docs/maps-data/data/gazetteer/` | Download (`models/reference/`); weights kept with SCD2 in Cloud SQL | Public domain |
