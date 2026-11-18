# Interfaces between stages

Agreed paths, schemas and names. Change them only after the team agrees.
Status legend: **live** (deployed), **agreed** (team signed off), **proposed** (draft).

## Accounts and cloud resources

| Item | Value | Notes |
|---|---|---|
| GCP project | `<project>` in us-central1 (ID in `tools/gcp/config.local.ps1`, not in git) | trial billing, never upgraded; scripts in `tools/gcp/` |
| Landing bucket | `gs://<project>-landing` | **live**; objects auto-delete after 30 days |
| Pub/Sub topics | `gridwatch-nyiso`, `gridwatch-eia` | **live**; audit subscriptions `*-audit`, 7-day retention |
| Cloud Run jobs | `nyiso-poller` (every 5 min), `eia-poller` (hourly at :20 UTC) | **live**; runtime SA `gridwatch-poller` |
| Secret Manager | `eia-api-key` (us-central1 only: org location policy) | read only by `gridwatch-poller` |
| GitHub | `ZihaoPeng35/gridwatch` (private) | CI: ruff + pytest on every push |
| Snowflake trial | _TBD_ | 30-day trial; **write the expiry date here** when created |
| Databricks | Free Edition workspace _TBD_ | serverless only, `availableNow` trigger only |

## Stage 1 landing layout (proposed)

All paths are relative to the landing root, which is the same in every sink:
`gs://<bucket>/`, `/Volumes/<catalog>/<schema>/landing/`, or `data/landing/` locally.

```
bronze/raw/{source}/{dataset}/{YYYY-MM-DD}/{dataset}_{YYYYMMDD}_{sha16}.csv.gz
bronze/normalized/{source}/{dataset}/{YYYY-MM-DD}/{dataset}_{YYYYMMDD}_{sha16}.jsonl.gz
_state/{source}/{dataset}/{YYYY-MM-DD}.json        # poller-private, not for consumers
```

- `{YYYY-MM-DD}` is the **file date as named by the publisher** (NYISO: Eastern date).
- `{sha16}` = first 16 hex chars of SHA-256 of the raw bytes served. Same bytes → same
  name; a revised file → a new name. Every version is kept, so Bronze is the revision log.
- Objects are immutable once written. Consumers may rely on "a path never changes".
- `raw` is byte-for-byte what the publisher served (gzip, `mtime=0`).

### Normalized record (JSON Lines), NYISO

One record per (entity, interval) sighting in one fetched file version.

| Field | Type | Meaning |
|---|---|---|
| `source` | string | `nyiso` |
| `dataset` | string | `pal`, `realtime_zone`, `realtime_gen`, `damlbmp_zone`, `isolf` |
| `entity` | string | zone or generator name as published (`N.Y.C.`, `CAPITL`; isolf uses its own spelling, e.g. `Capitl`, plus `NYISO` total) |
| `ptid` | int \| null | NYISO point ID (null for isolf) |
| `ts_local` | string | wall time as published, ISO, no offset |
| `tz_abbrev` | string \| null | `EST`/`EDT` when the file says so (pal only) |
| `ts_utc` | string | resolved instant, `YYYY-MM-DDTHH:MM:SSZ` |
| value fields | float \| null | `load_mw` (pal); `lbmp_usd_mwh`, `mcl_usd_mwh`, `mcc_usd_mwh` (LBMP files); `load_forecast_mw` (isolf). Blank → null |
| `is_lookahead` | bool | interval was after `fetched_at_utc` (advisory / forecast at fetch time) |
| `source_file` | string | publisher filename, e.g. `20261117pal.csv` |
| `row_num` | int | 1-based line number in the raw file (header = 1) |
| `fetched_at_utc` | string | when the poller fetched this version |

**Natural key for Silver:** `(dataset, entity, ts_utc)`. Latest `fetched_at_utc` wins;
within one file, highest `row_num` wins. Nothing is final when landed.

### Open questions (stage 1 to verify)

1. **Interval convention.** `pal` timestamps start at `00:00`, `realtime_zone` at `00:05`.
   This suggests `pal` = interval start and `realtime_*` = interval end. We store the
   published time as-is and will confirm against NYISO technical bulletins / gridstatus
   before Silver derives `interval_start_utc`.
2. **Look-ahead granularity.** Beyond "now", `realtime_zone` switches from 5-min to 15-min
   steps out to ~+2.5 h (observed 2026-11-17 20:02 ET).
3. **When is an interval final?** Proposal: final once a later fetch of the next day's file
   exists, or 24 h after the interval — to agree with stage 2/3.

## Stage 1 run metrics (proposed)

The poller prints one JSON line per (dataset, file date) per run, `event = "nyiso_poll"`:
`status` (`landed | unchanged | not_modified | not_published | header_drift | error`),
`attempts`, `bytes`, `digest`, `records`, `lookahead_records`, `duplicate_keys`, `bad_rows`,
`max_actual_ts_utc`, `lag_seconds` (wall clock minus newest non-look-ahead interval; only
meaningful for real-time datasets). These feed the metrics table and `docs/evidence/`.

## EIA-930 live batch (live)

One artifact pair per hourly run, named by the SHA-256 of the data (respondent, type, period, value):

```
bronze/raw/eia/region_data/{run UTC date}/region_data_{YYYYMMDD}_{sha16}.jsonl.gz         # API pages as served, key scrubbed
bronze/normalized/eia/region_data/{run UTC date}/region_data_{YYYYMMDD}_{sha16}.jsonl.gz
```

Normalized fields: `source`, `dataset`, `entity` (respondent code), `entity_name`, `type` (`D`, `DF`),
`period` (as published, `YYYY-MM-DDTHH`, UTC), `period_utc`, `value_mwh` (null if blank),
`value_units`, `is_future`, `row_num`, `fetched_at_utc`. Window: last 48 h plus the next 24 h
(day-ahead forecasts). **Natural key for Silver:** `(entity, type, period_utc)`, latest fetch wins.

Respondents are not all BAs: a Nov 18 batch had 67 respondents = 53 BAs (52 with `DF`; SPA reports
demand only) + 14 EIA regional totals (`ingest.eia.REGIONS`: US48, CAL, CAR, CENT, FLA, MIDA, MIDW,
NE, NW, NY, SE, SW, TEN, TEX). Regional totals sum BAs already in the feed, so per-BA facts
(`FACT_BA_HOUR`) must exclude them; keep them only as a reconciliation check (sum of BAs ≈ region).

Open question: confirm that API `period` is hour-ending like the bulk file's "UTC Time at End of Hour"
(join a few hours of NYIS against the bulk file before Silver derives hour boundaries).
