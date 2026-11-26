# Evidence

Everything here was exported from the live services so it survives their teardown. Each folder
says which script wrote it. Re-run the scripts (README "Proving the numbers") to refresh it.
No raw NYISO files are stored here: only counts, aggregates and query results.

| Folder | What it proves | Written by |
|---|---|---|
| `numbers/` | **Q1–Q4 recomputed on a second engine.** The app's SQL on Snowflake and independent Spark SQL on Databricks Gold give the same numbers: 66 of 66 comparisons on Nov 26. | `tools/check_numbers.py` |
| `reconciliation/` | **Source vs warehouse.** Every export manifest (rows, key range, sums) matches Snowflake STAGE and DW, including revised rows: 159 of 159 checks on Nov 26. | `tools/reconcile.py` |
| `warehouse/` | **The numbers behind every page.** `queries/*.csv` holds the output of all 25 app queries; also table row counts and the load history. `ROWS_LOADED` vs `ROWS_MERGED` shows the idempotent MERGE: rows loaded again unchanged are not rewritten. | `tools/export_warehouse_evidence.py` |
| `lake/` | **The medallion and the stream.** Rows per Bronze/Silver/Gold table, per-stream micro-batches and lag, how often values were revised after first sight, and EIA vs NYISO for the same grid. | `tools/export_lake_evidence.py` |
| `eda/` | **EDA at scale.** Shape, blank cells, error distributions, DST and duplicate checks, price extremes. | batch job `eda` step, `tools/eda_to_evidence.py` |
| `cloudsql/` | **SCD2 in the operational store.** Reloading the same reference data changes nothing (idempotent). | `tools/gcp/12_load_reference.ps1` |
| `scd2/` | **History that changed.** Price nodes that retired or first appeared, with their validity ranges. | `tools/build_price_nodes.py` |
| `final/` | **The live stream on GCP.** Every poller run per dataset (status, rows, look-ahead rows, lag), plus totals: NYISO 1,079 executions with 0 failures; volume-sync 301 runs with 0 errors and 598 of 598 Pub/Sub events acked; GCS object counts. The EIA failures of Nov 26 are an EIA API outage (see `docs/plan.md`). | `tools/gcp/export_evidence.ps1`, then `tools/summarize_stream_evidence.py` with `GRIDWATCH_EVIDENCE_DIR=final` |
| `week8/` | **The Week 8 check-in slice.** Poller runs, lag and early forecast-error tables. | `tools/gcp/export_evidence.ps1`, `tools/summarize_stream_evidence.py`, `tools/week8_eda.py` |

## Reading the two checks

- **Reconciliation** (`reconciliation/`) asks: did every row Databricks exported arrive in Snowflake unchanged? It checks counts, key ranges and column sums per export run.
- **Numbers check** (`numbers/`) asks: do the answers agree? It runs the Q1–Q4 queries on both engines. The two SQL texts share no code: the Snowflake side goes through the star schema (surrogate keys, `DIM_DATE`, SCD2 labels), the Databricks side reads Gold's flat columns. So a wrong join in the star would show up here even if the load were perfect.
- **Frozen window:** the numbers check stops 5 days before the run, because the live job rewrites the last 72 hours of Gold every 15 minutes. Live alerts are compared below the window of the newest run Snowflake has merged.
- **Tolerances:** floats must agree to 1e-9 relative. Snowflake rounds an integer divided by an integer to 6 decimals, so shares of counts get 1e-6 absolute.
