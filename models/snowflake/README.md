# Snowflake warehouse (`GRIDWATCH`)

Stage 3 of GridWatch: Gold exports and Cloud SQL reference data land in Snowflake, load into a
star schema, and are reconciled against their source. The contract is in `docs/interfaces.md`
("Lakehouse and warehouse contracts") and `lake/contracts.py`.

```
gs://<bucket>/exports/{gold_table}/{run_id}/part-*.parquet ──COPY──> STAGE.<GOLD_TABLE> ──MERGE──> DW facts
gs://<bucket>/exports/_manifests/{gold_table}/{run_id}.json ──COPY──> OPS.EXPORT_MANIFEST ──> OPS.RECONCILE
gs://<bucket>/reference/{table}/{YYYYMMDD}_{sha16}.csv ──COPY──> STAGE.REF_* ──MERGE (SCD2)──> DW dims
```

| File | What | Run as |
|---|---|---|
| `00_bootstrap.sql` | warehouse `GRIDWATCH_WH`, resource monitor, roles, service users, database, schemas | ACCOUNTADMIN, once |
| `01_integration.sql` | GCS storage integration, file formats, stages `STAGE.EXPORTS` / `STAGE.REFERENCE` | loader |
| `02_dims.sql` | `DIM_DATE`, `DIM_HOUR`, `DIM_TEMP_REGIME` (filled), SCD2 dims, bridge, unknown members | loader |
| `03_facts.sql` | facts, STAGE landing tables, `OPS.LOAD_LOG`, `OPS.RECONCILIATION`, `OPS.EXPORT_MANIFEST`, `OPS.GOLD_TABLE_MAP` | loader |
| `04_load_procs.sql` | `OPS.LOAD_REFERENCE`, `OPS.LOAD_MANIFESTS`, `OPS.LOAD_GOLD`, `OPS.MERGE_*`, `OPS.LOAD_ALL` | loader |
| `05_tasks.sql` | `OPS.LOAD_ALL_TASK` (created **suspended**) | loader |
| `06_views.sql` | serving views `DW.V_*`, `OPS.V_RUN_STATUS` | loader |
| `90_reconcile.sql` | `OPS.V_INTEGRITY_CHECKS`, `OPS.RECONCILE(run_id)` | loader |
| `99_teardown.sql` | suspend the task and the warehouse (DROPs commented out) | loader |

Every file is safe to re-run: tables are `CREATE ... IF NOT EXISTS`, procedures/views/tasks are
`CREATE OR REPLACE`, static dimensions are MERGEd.

## Order of operations

PowerShell, from the repo root (`$py = ".venv\Scripts\python.exe"`). Nothing below runs by itself.

1. **Bootstrap (ACCOUNTADMIN, once).** Key pairs live in `~/.snowflake/` (never the repo). If they
   do not exist yet: `& $py models/snowflake/keypair.py --user GRIDWATCH_LOADER_SVC --name gridwatch_loader`
   and the same for `GRIDWATCH_RO_SVC` / `gridwatch_ro`. Then
   ```
   & $py models/snowflake/deploy.py render-bootstrap --out data/snowflake_bootstrap.sql
   ```
   reads the two `.pub` files and writes the bootstrap with the public keys filled in
   (`data/` is gitignored). Paste it into a Snowsight worksheet, role ACCOUNTADMIN, Run All.
   Check `DESC USER GRIDWATCH_LOADER_SVC` shows `RSA_PUBLIC_KEY_FP`.
2. **Connection.** Add a `gridwatch` connection to `~/.snowflake/connections.toml`
   (account, user `GRIDWATCH_LOADER_SVC`, `authenticator = "SNOWFLAKE_JWT"`,
   `private_key_file`, role `GRIDWATCH_LOADER`, warehouse `GRIDWATCH_WH`), or set
   `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE`,
   `SNOWFLAKE_PRIVATE_KEY_PATH`. `SNOWFLAKE_CONNECTION` picks another connection name.
3. **Deploy 01–06 + 90.** `$env:GRIDWATCH_BUCKET = "<bucket>"` then
   `& $py models/snowflake/deploy.py apply --dry-run` (prints the SQL) and
   `& $py models/snowflake/deploy.py apply`. A subset: `--files 04,90`.
4. **Bucket grant.** Copy `STORAGE_GCP_SERVICE_ACCOUNT` from the `DESC STORAGE INTEGRATION`
   output of step 3, then `tools/gcp/07_snowflake_gcs_grant.ps1 -ServiceAccount <sa>`.
   Check `LIST @GRIDWATCH.STAGE.EXPORTS;`.
5. **Reference data.** `CALL GRIDWATCH.OPS.LOAD_REFERENCE();` (needs the Cloud SQL exports in
   `reference/`).
6. **Gold.** `CALL GRIDWATCH.OPS.LOAD_ALL();` or one table: `CALL GRIDWATCH.OPS.LOAD_GOLD('ba_hour');`.
   `SELECT * FROM GRIDWATCH.OPS.V_RUN_STATUS;` shows each export run (PARTIAL / READY / MERGED).
7. **Schedule** (only for the live window): `ALTER TASK GRIDWATCH.OPS.LOAD_ALL_TASK RESUME;`
8. **Reconcile.** `& $py tools/reconcile.py` → table on screen +
   `docs/evidence/reconciliation/reconciliation_<date>.json/.csv`; exit code 1 on any FAIL.
9. **Teardown.** `& $py models/snowflake/deploy.py apply --files 99`.

## Design notes

- **Grain.** `FACT_BA_HOUR` = BA × UTC hour (EIA's finest grain with both demand and the
  day-ahead forecast). `FACT_NYISO_ZONE_HOUR` = zone × hour, `FACT_NODE_PRICE_HOUR` = node × hour,
  `FACT_LIVE_ALERT` = entity × alerted hour, `FACT_STREAM_BATCH` = stream × micro-batch.
  Facts keep the natural key next to the surrogate key and MERGE on the natural key.
- **SCD2.** Reference CSVs already carry `valid_from / valid_to / is_current`; dims MERGE on
  (natural key, `VALID_FROM`). Facts take the version with `VALID_FROM <= HOUR_START_UTC < VALID_TO`;
  the first version of each key also covers earlier hours (Cloud SQL seeds in 2026 describe
  entities that existed since 2005). Missing dims → SK `-1`; `OPS.RESOLVE_FACT_KEYS` re-points facts
  when dims arrive or change.
- **Local time.** `DATE_KEY` / `HOUR_KEY` come from `CONVERT_TIMEZONE('UTC', DIM_BA.TIME_ZONE, …)`
  (NYISO: `America/New_York`); reconciliation checks them against Gold's `local_date / local_hour`.
- **Idempotency with at-least-once exports.** COPY load history skips copied files; staged rows
  are claimed and marked `MERGED_AT` in one transaction; the MERGE source is deduped on the natural
  key (newest `UPDATED_UTC`, then `RUN_ID`, `FILE_NAME`, `FILE_ROW`); DW rows change only for a
  version that is not older and differs. A run merges only after its manifest arrived and at
  least `manifest.rows` rows are staged (`LOAD_GOLD(t, FALSE)` skips that gate).
- **All timestamps are UTC** `TIMESTAMP_NTZ`; the account, the service users, the task and every
  connector session use `TIMEZONE = 'UTC'`.

## What the export side must provide

- `run_id` sorts in time order as a string (e.g. `20261201T120000Z`); it is the path segment
  `exports/{gold_table}/{run_id}/` and decides ties between equal `updated_utc`.
- Spark session time zone UTC; part files `*.parquet`; column names exactly as `lake.contracts.GOLD`.
- Manifest `{table, run_id, rows, min_key, max_key, sums}`: `rows` = distinct keys exported,
  `min_key/max_key` = the table's event column (`OPS.GOLD_TABLE_MAP.EVENT_COL`) as an ISO string
  (or an object keyed by column name), `sums` = `{column: sum}` using Gold column names, ideally
  including the main measure (`demand_mw`, `actual_mw`, `rt_lbmp_avg`, `p90_abs_pct_error`,
  `bias_pct`, `abs_pct_error`, `rows_in`).

## Cost (trial: $400 of credit, 30 days)

- `GRIDWATCH_WH` is XSMALL: **1 credit/hour while running**, billed per second with a 60 s
  minimum per resume, `AUTO_SUSPEND = 60`. An idle warehouse costs nothing.
- The task resumes the warehouse every run: ~2 minutes ≈ 0.033 credits per run, so
  **~3.2 credits/day at 15 minutes**, ~0.8/day hourly. Resume it only while recording.
- `GRIDWATCH_RM` caps warehouse credits per month (default 50, `CREDIT_QUOTA` template variable):
  notify 75 %, suspend 90 %, hard stop 100 %. It does not cover serverless features (none used).
- Storage: a few GB at ~$23/TB-month, i.e. cents. No clustering keys (automatic clustering would
  spend credits).
