# GridWatch build plan (revised Nov 29)

**Goal:** all work except recording is done by **Thu Dec 3, 2026**. Fri Dec 4 – Sat Dec 5 are
buffer days. Recording starts Dec 5 while the streams are live. After that, evidence export and
teardown, and submission by Dec 10 (Dec 11 is buffer). All dates are U.S. Central time.

## Decisions

- **Streams:** they stay on until the recording is done.
- **Always on (Dec 5):** the professor wants the pipeline to keep running and does not require
  Databricks, whose Free Edition quota cannot run the live stream all the time. Plan: record the
  Databricks version on Dec 5 as the fallback, then move the live stream to a Spark job on Cloud
  Run (`docs/design/live-stream-on-gcp.md`). **Dropped Dec 7:** no time left for the move, so we
  submit the Databricks version and finish the presentation recording as planned.
- **Data scope** (Nov 25) is sized to show the project well, not to process everything:

  | Data | Scope | Size |
  |---|---|---|
  | EIA-930 bulk BALANCE | 2015-07 → now | full; Q1 needs it |
  | NYISO `pal`, `isolf`, `damlbmp_zone`, `realtime_zone` | 2015-07 → now | small files |
  | NYISO `realtime_gen` (nodal prices) | 2024-01 → now in Databricks | ~230 M rows of the ~1 B-row, 12.2 GB-zipped history |
  | Weather actuals: NOAA ISD-Lite (no quota) | 2015-07 → now for all 120 points | hourly station observations, ~150 MB |
  | Weather day-ahead forecast and ERA5: Open-Meteo `forecast_d1`, `era5` | 2023-07 → now | one daily run per free per-IP quota; last run Nov 26 |

  Q1 (including by temperature regime) uses the full 2015–2026 span; Q2 (forecast vs actual temperature) uses 2023-07 onward.
- **Q3:** zone level is in scope. Node level is the trim: Gold `node_price_hour` covers 2024+ only.
- **Snowflake:** the project trial was created Nov 25 ($400 credit, 30 days, so it expires about Dec 25).

## Status (Nov 29, 23:30 UTC)

| Piece | State |
|---|---|
| Pollers (NYISO 5 min, EIA hourly) → GCS + Pub/Sub | live since Nov 16/17, 0 failures |
| volume-sync (Pub/Sub events → Databricks Volume; hourly reconcile; Gold exports → GCS) | live since Nov 25 |
| Databricks live job (`gridwatch-stream`, every 15 min, ~210 s per run) | live Nov 25–29; **paused since Nov 29** to save the Free Edition quota for the recording (see the incident below); exports Gold, live alerts and the micro-batch log |
| History backfill (Cloud Run `backfill`) | done Nov 26: NYISO, EIA-930, NOAA ISD (2015+) and Open-Meteo `era5` / `forecast_d1` (2023-07+) for all 120 points |
| Reference data + Cloud SQL SCD2 (`gridwatch-ref`) | seeded and exported (779 price nodes, 10 retired); instance stopped when idle |
| Batch Bronze → Silver → Gold + EDA (`gridwatch-batch`) | done: Silver 290.7 M rows, Gold `ba_hour` 6.35 M, `node_price_hour` 18.4 M; EDA in `docs/evidence/eda/` (run 20261126T031942Z) |
| Snowflake star, loads, reconciliation | loaded; reconciliation **159/159** after the final history load, Nov 26 (`docs/evidence/reconciliation/`) |
| Q1–Q4 numbers check | the app SQL on Snowflake vs independent Spark SQL on Gold: **66/66** match, Nov 26 (`docs/evidence/numbers/`) |
| Streamlit in Snowflake + MCP server | deployed and registered; all 25 app queries run on the live warehouse |
| GitHub Actions CI + deploy (WIF) | on: every green CI on `main` rebuilds the image and updates the Cloud Run jobs |
| EIA recovery after the Nov 26 outage | automatic: the 48 h re-read refilled the gap (Snowflake has 1,267 of 1,272 BA-hours for Nov 26, as on a normal day) |
| Final deck, speaker scripts, polished app | done Nov 29: `tools/build_final_deck.py` (numbers read from `docs/evidence/`), app polish deployed to Streamlit in Snowflake, `tools/package_submission.ps1` |

## Incident: EIA API outage (Nov 26)

- **What happened:** from about 04:20 UTC the EIA data API timed out on every request (HTTP 504 from its CDN after 60 s, even for a 6-hour single-BA query). One poll got through at 08:20; Gold `ba_hour` stops at 06:00 UTC.
- **Our bug it exposed:** 5 attempts × 60 s outlasted the 300 s task timeout, so Cloud Run killed tasks mid-retry and retried them for nothing. Fixed in `6008713`: a fetch deadline (EIA 240 s, NYISO 200 s). Verified live at the 21:20 UTC run: four attempts, the last one's read timeout cut to 50 s, then a logged `deadline reached` error and a clean exit before the task limit.
- **Recovery is automatic:** each run re-reads 48 h and landing is idempotent, so the first good run fills the gap. For an outage longer than 48 h, run once with a longer window: `gcloud run jobs execute eia-poller --region=us-central1 --update-env-vars=EIA_LOOKBACK_HOURS=96`.
- **Meanwhile:** the Q4 panel and the Overview page show the data's real age (`LAST_HOUR_UTC`), so they say the BA numbers are stale instead of hiding it.

## Incident: Databricks Free Edition usage limit (Nov 29)

- **What happened:** after 73 runs (the last at 18:09 UTC) Databricks refused new runs for the whole account ("Triggering new runs ... is currently disabled temporarily"), and the SQL warehouse would not start ("Cannot create the resource, please try again later"). Nov 26–28 ran all 96 runs a day.
- **Effect:** none on the landing side. The pollers and volume-sync keep writing to GCS and the Volume; the stream resumes from its checkpoint when the limit lifts, and the Snowflake task merges whatever exports exist. The Q4 panel shows the data's age, so it reads "not running" instead of pretending to be live. `tools/check_numbers.py` needs the SQL warehouse and waits too.
- **How much we get:** Databricks publishes no number, only a fair-usage policy: past the quota, compute is unavailable "for the rest of the day (and in extreme cases, the rest of the month)", with no reset time stated. Measured job run time of `gridwatch-stream` (96 runs a day, median ~210 s each): Nov 26 318 min, Nov 27 334 min, Nov 28 334 min, all fine; Nov 29 cut off at 248 min. So the limit is not a fixed daily amount; it likely counts usage over several days. LinkedIn identity verification raises Free Edition limits (account owner's choice).
- **Decision (Nov 29):** the stream is paused until it is needed (`databricks bundle deploy -p <profile> --var stream_pause=PAUSED`). Pollers and volume-sync keep landing data, so nothing is lost. A recording needs only ~2–3 h of live runs (~12 runs, ~40 min of compute).
- **Resume, step 1 (the day before recording): catch up once.** The live job recomputes only the last `gold_hours` (72) of Gold, so hours older than that from the pause would never reach Gold. Run once with a window back to Nov 28 00:00 UTC (EIA revises up to 48 h back), e.g. 168 h when resuming by Dec 5 00:00 UTC:
  `databricks bundle deploy -p <profile> --var stream_pause=PAUSED --var gold_hours=168`, then `databricks bundle run gridwatch_stream -p <profile>` (one run; the first one also works through the Auto Loader backlog, so it takes longer than 3.5 min).
- **Resume, step 2 (2–3 h before recording):** `databricks bundle deploy -p <profile>` (defaults: UNPAUSED, every 15 min, `gold_hours` 72). Avoid ad-hoc SQL-warehouse queries that day.
- **Fallback:** if Databricks refuses runs on recording day, use the backup screen recording from the dry run; GCP keeps landing, and the stream catches up from its checkpoint later.

## Remaining work, by day

| Day | Work |
|---|---|
| Thu 11/26 | Done: last Open-Meteo day, batch `--only weather,gold,export,eda`, Snowflake reload, reconciliation green. Retired BAs labeled by their last version. Stream metrics in Snowflake. Q4 two tiers. |
| Fri 11/27 | Done early (Nov 26): Q1–Q4 recomputed on Gold, 66/66 (`tools/check_numbers.py`). Evidence export covers Databricks (`export_lake_evidence.py`) and Snowflake (`export_warehouse_evidence.py`, all 25 query outputs). Still open: the GCP log export, which needs a fresh `gcloud auth login`. |
| Sat 11/28 | Done early (Nov 26). Q4 alerts: two tiers. Teardown dry run: `-Delete -DryRun` lists 22 resources, which matches a full project inventory once the two buckets Cloud Build created on its own (sources, logs) were added. Cloud SQL is already stopped. Pausing now also suspends Snowflake. GCP stream evidence exported to `docs/evidence/final/`. |
| Sun 11/29 | Done: the whole hand-off list (deck and scripts, findings, Streamlit polish deployed, EDA and data-model slides, architecture diagram, data dictionary) and the submission packaging script. EIA gap filled. |
| Mon 11/30 | Each member rehearses their script and checks their slides' numbers (`docs/handoff.md`). |
| Tue 12/1 – Fri 12/4 | Planned freeze and recording slipped to Dec 5. |
| Sat 12/5 | Done: Databricks catch-up run (17:06 UTC), stream on every 15 min (17:13 UTC), Q4 wording fix deployed. Edgar: record the two demo videos (Databricks version, kept as the fallback), retake the Q4 screenshot, `tools\freeze_deck.ps1`, then the interim cadence (Databricks and Snowflake loads hourly); no teardown. |
| Mon 12/7 | Done: both demo videos recorded (Dec 5); evidence frozen as of Dec 5 (reconciliation 210/215, numbers 64/66, gaps explained on the proof slide); deck A built. The Cloud Run move is dropped. |
| Mon 12/7 – Thu 12/10 | Each member records their part from deck A. Join the parts, package the zip, submit by Fri Dec 11. |

## Hand-off (the last ~20 %)

Done Nov 29; `docs/handoff.md` lists where each item landed and what each member still does
(rehearse and record). Not built: the optional NWS observation poller and a Q3 node-level deep
dive (the node level stays a table on the Q3 page).

## Cloud resources and cost (all on trial credit)

| Resource | Cost |
|---|---|
| Cloud Run jobs + 3 Scheduler jobs + Pub/Sub + Secret Manager | within or near the free tier, about $2–3 in November |
| GCS (stream + backfill, ~10 GB) | about $0.20/month |
| Cloud SQL `db-f1-micro` | about $0.55/day running. Stop when idle: `gcloud sql instances patch gridwatch-ref --activation-policy=NEVER` |
| Snowflake XSMALL, `AUTO_SUSPEND=60`, resource monitor | about $1–5/day of the $400 credit |
| Databricks Free Edition | free (serverless usage limits apply) |
