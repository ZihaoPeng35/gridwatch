# Stage 1 landing design

**Decision (Edgar, 2026-11-17): option A.** The poller writes GCS, then the Databricks Volume, then publishes one small event message to Pub/Sub. Option C stays as a possible later upgrade.

Open question from `CLAUDE.md`: does the poller write GCS + Databricks Volume + Pub/Sub
itself, or publish to Pub/Sub and let a Pub/Sub Cloud Storage subscription land files?

## Measured inputs (2026-11-17, ~20:05 ET, local poller run)

| Dataset | Raw size now | gzip | Rows | Note |
|---|---|---|---|---|
| pal | 143 KB | small | 2,695 | ~18 min behind real time |
| realtime_zone | 207 KB | small | 3,870 | 165 look-ahead rows |
| realtime_gen | **12.4 MB** | **2.36 MB** | 193,758 | grows to ~14 MB by midnight |
| damlbmp_zone, isolf | 11–17 KB | small | 360 / 1,728 | change ~once a day |

The whole daily file is re-served every few minutes (NYISO has no incremental feed).
Pub/Sub's max message size is 10 MB, so a full `realtime_gen` file cannot be a message.

## Options

**A. Poller writes all three (recommended).**
Poller → GCS object (precondition `if_generation_match=0` = create-only) → Volume via
Files API (`overwrite=false`) → publish one small *event* message per new file version
`{source, dataset, file_date, digest, gcs_uri, volume_path, records, max_actual_ts_utc, lag_seconds}`.
- Simplest: one container, one place for retries. Same content-hash naming everywhere,
  so any retry is a no-op. A `_published/{digest}` marker makes publishing at-least-once
  without re-sending on every run; consumers dedupe on `digest`.
- Pub/Sub carries the *event stream* (new data arrived, lag, counts): monitoring, the
  Q4 alerting hook, and any future subscriber. Data itself flows through files, which
  is what Auto Loader wants.
- Cost: Pub/Sub free tier 10 GB/month; messages are <1 KB. GCS 5 GB-month free.

**B. Poller publishes records; Pub/Sub → GCS subscription lands files.**
- Breaks on `realtime_gen` (>10 MB) unless we split into many messages.
- File names/batching are controlled by the subscription, so our content-hash
  idempotency is lost; Pub/Sub is at-least-once → duplicates in Bronze.
- Still needs a second hop GCS → Volume, because Free Edition cannot mount our bucket.

**C. Event-driven variant of A.** Poller writes GCS only; GCS's own bucket notification
publishes `OBJECT_FINALIZE` to Pub/Sub; a push subscription triggers a small Cloud Run
service that copies to the Volume. Very "production", decoupled, retries via Pub/Sub
redelivery — but two more moving parts to deploy, debug and tear down.

## Recommendation

A now; C is the upgrade story for the presentation if time allows.

Volume control for `realtime_gen`: poll it every **15 min** instead of 5 (≈ 96 versions/day,
≈ 0.3 GB/day raw+normalized after gzip vs ≈ 0.9 GB/day at 5 min). Later optimization:
land only rows that changed vs the previous version in `normalized/`.
