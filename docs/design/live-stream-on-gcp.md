# Live stream on GCP (proposal)

**Status (2026-12-07): dropped.** There was no time left for the move, so we submit the Databricks version. The proposal stays here as future work.

**Earlier status (2026-12-05): proposed. Fallback first.** We record the demos with the current
Databricks stream today, and keep that recording as the fallback. Then we try moving the live
stream to a Spark job on Cloud Run. If the move fails or runs late, we submit the Databricks
version.

## Why

- **The professor wants the pipeline to keep running.** He said so in class, and he does not
  require Databricks. This replaces the "build, record, shut down" approach in `CLAUDE.md`.
- **Databricks Free Edition cannot run the stream all the time.** At 96 runs a day (every
  15 min, ~210 s each), Nov 26–28 used 318–334 min a day, and then on Nov 29 the account was
  cut off after 248 min (`docs/plan.md`, "Incident: Databricks Free Edition usage limit").
  Databricks publishes no limit, so we cannot plan around it.

## What moves and what stays

| Part | Where now | After the move |
|---|---|---|
| Pollers, Pub/Sub, GCS landing | Cloud Run + Scheduler | unchanged |
| History batch: Bronze → Silver → Gold (~290 M rows), EDA | Databricks `gridwatch-batch` | unchanged (done Nov 26; rerun only if needed) |
| Live stream: `bronze/normalized/` → Silver → Gold → `exports/` | Databricks `gridwatch-stream` | Spark in a Cloud Run job |
| `volume-sync` (GCS ↔ Volume) | Cloud Run + Scheduler | paused (the Cloud Run stream reads and writes GCS directly); its Scheduler slot goes to the stream |
| Snowflake loads, Streamlit, MCP | Snowflake | unchanged (same `exports/` contract) |

In the deck this becomes a Lambda-style split: Databricks is the batch layer for the volume
path, and a GCP job is the speed layer for the live path. Both write the same Gold contract
(`lake/contracts.py`), and Snowflake merges both.

## Why the code ports easily

The Volume is a mirror of the bucket with the same relative layout (`docs/interfaces.md`). A
GCP job can therefore read `gs://<bucket>/bronze/normalized/...jsonl.gz` and write
`gs://<bucket>/exports/...` directly, and nothing changes for Snowflake. In `streaming/` and
`lake/` (1,263 lines), only three things depend on Databricks:

| Databricks feature | Where | Replacement |
|---|---|---|
| Auto Loader (`cloudFiles`) | `streaming/pipeline.py` `run_streams` | Spark file source (`readStream.format("json")`, explicit schema, `trigger(availableNow=True)`, checkpoint on GCS) |
| Unity Catalog tables (`workspace.gridwatch_*`) | `setup`, `saveAsTable`, `spec.fqn` | Delta tables at GCS locations, registered at the start of each run (`CREATE TABLE IF NOT EXISTS ... USING DELTA LOCATION 'gs://...'`), because a Cloud Run container starts with an empty metastore |
| `dbutils.fs.ls` | `_list_csv`, `stream_job.py` | Hadoop FileSystem listing on `gs://` (the code already takes `dbutils=None`) |

MERGE, the Gold SQL (`lake/gold.py`), the alert norms and the export manifests are standard
Spark SQL + Delta and stay as they are. `lake/` is shared with stage 2: add a table-location
option only, with no refactor.

## Options considered

| Option | Verdict |
|---|---|
| **Spark (local mode) + Delta + GCS connector in a Cloud Run job, every 15 min** | **Chosen.** Same pattern as the pollers (Docker, GitHub Actions, Cloud Run, Scheduler), scales to zero, near-free |
| Spark Structured Streaming always on, in a container on a small Compute Engine VM | Truly continuous (ProcessingTime trigger), but it needs an always-on VM (~$1.6/day for e2-standard-2) and we would have to look after it |
| Dataproc Serverless | Needs at least 12 vCPU (driver 4 + 2 executors × 4). The GCP free trial caps running vCPUs at 8 (to confirm) |
| Dataflow (Apache Beam) | Means a full rewrite in Beam |
| Snowflake-native (Snowpipe + streams/tasks) | Drops Spark Structured Streaming, the streaming tool the TA confirmed |
| Databricks at a lower cadence | Interim only (below). The limit is still unknown |

## Design sketch

- **Image:** Python + PySpark 3.5 + `delta-spark` + the GCS connector jar, built by the existing
  GitHub Actions deploy. The image is large (~1 GB, JDK + Spark); check its cold start.
- **Job:** `gridwatch-stream` on Cloud Run, 2 vCPU / 4 GiB (to size), one task, no parallelism.
  Its task timeout stays below the 15 min interval, so two runs never overlap (Delta on GCS
  supports one writer at a time).
- **State on GCS:** `gs://<bucket>/lake/{bronze,silver,gold}/<table>/` and
  `gs://<bucket>/lake/_checkpoints/<stream>/`.
- **Seed once:**
  - Reference tables and `ba_error_norm` come from the newest `exports/` (Gold history, already
    in GCS).
  - Live Silver comes from the last ~3–7 days of `bronze/normalized/` (the first run's file
    source reads them all). That covers EIA's 48 h revisions and the 72 h Gold window.
- **Schedule:** Cloud Scheduler every 15 min. Reuse the `volume-sync` slot, so we stay at three
  Scheduler jobs.
- **Metrics:** unchanged. The job still writes `stream_batches` (rows, lag) to `exports/`, so
  `FACT_STREAM_BATCH` and the app's Pipeline status page keep working.

## How we prove it

1. Run both streams for a few runs, the Databricks one at its interim cadence, and compare each
   run's Gold export manifests (`rows`, `min_key`, `max_key`, `sums`) for the same window.
   Matching manifests are evidence for `docs/evidence/`.
2. Then switch the Snowflake loads over to the new exports only, and pause `gridwatch-stream` on
   Databricks.
3. Re-run the reconciliation (`tools/check_numbers.py`, the reconciliation checks).

## Cost (all on trial credit, estimates)

- **Cloud Run:** ~150 s × 2 vCPU × 96 runs ≈ 29k vCPU-s and 58k GiB-s a day. That fits the
  monthly free tier (180k vCPU-s, 360k GiB-s) for about 6 days, then costs ~$0.5–0.7 a day.
- **GCS:** operations and storage are minor (live tables are small).
- **Snowflake:** a load every 15 min resumes XSMALL for ~2 min, ≈ 3 credits a day. The trial
  ($400) ends ~Dec 25, and that is also the end of "always on" unless we rebuild on a new trial.
- **GCP trial:** check the remaining credit and the end date on the billing page.

## Interim, after today's recording

The professor wants the pipeline to keep running, so **do not run `tools\gcp\99_teardown.ps1`**
after the recording. Lower the Databricks cadence instead, to stretch the Free Edition quota
until the Cloud Run stream takes over:

- Databricks hourly at :24, about 85 min of compute a day:
  `databricks bundle deploy -p a7 --var "stream_cron=0 24 * * * ?"`
- Snowflake loads hourly, after that run:
  `python -m models.snowflake.deploy apply --files 05 --var "TASK_SCHEDULE=USING CRON 32 * * * * UTC"`
- Pollers and `volume-sync` keep running as they are.

## Deck and recording impact

Only Edgar's part changes: the architecture and streaming slides and the pipeline demo.
Lewen's (Databricks batch), Wenyu's (Snowflake) and Xuefei's (Q4 and Claude) slides do not
depend on where the live stream runs, so they can record from today's frozen deck.

If the move lands, Edgar:
- rebuilds only his own slides;
- re-records the pipeline demo with the Cloud Run job list;
- records his part again.

Keep the numbers on his slides consistent with the frozen deck that the others recorded from.

## Timeline (due Fri Dec 11)

| Day | Work |
|---|---|
| Sat 12/5 | Record the Databricks demos (fallback), retake the Q4 screenshot, freeze the deck, switch to the interim cadence |
| 12/5–6 | Port `streaming/` to plain Spark + Delta on GCS; image; tests on fixtures |
| 12/6–7 | Create the Cloud Run job (ask before creating it), seed, run in parallel, compare manifests, cut over |
| 12/7–8 | README, architecture diagram, `docs/interfaces.md`, Edgar's slides; re-record the pipeline demo |
| 12/8–10 | Teammates record (not blocked by the move); join the parts, package, submit |
