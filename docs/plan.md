# GridWatch build plan (revised Nov 25)

**Goal:** all work except recording is done by **Thu Dec 3, 2026**. Fri Dec 4 – Sat Dec 5 are
buffer days. Recording starts Dec 5 while the streams are live. After that, evidence export and
teardown, and submission by Dec 10 (Dec 11 is buffer). All dates are U.S. Central time.

## Decisions

- **Streams:** they stay on until the recording is done.
- **Data scope** (Nov 25) is sized to show the project well, not to process everything:

  | Data | Scope | Size |
  |---|---|---|
  | EIA-930 bulk BALANCE | 2015-07 → now | full; Q1 needs it |
  | NYISO `pal`, `isolf`, `damlbmp_zone`, `realtime_zone` | 2015-07 → now | small files |
  | NYISO `realtime_gen` (nodal prices) | 2024-01 → now in Databricks | ~230 M rows of the ~1 B-row, 12.2 GB-zipped history |
  | Weather actuals: NOAA ISD-Lite (no quota) | 2015-07 → now for all 120 points | hourly station observations, ~150 MB |
  | Weather day-ahead forecast: Open-Meteo `forecast_d1` | 2023-07 → now | finishes in the next daily run (free per-IP limit) |

  Q1 (including by temperature regime) uses the full 2015–2026 span; Q2 (forecast vs actual temperature) uses 2023-07 onward.
- **Q3:** zone level is in scope. Node level is the trim: Gold `node_price_hour` covers 2024+ only.
- **Snowflake:** the project trial was created Nov 25 ($400 credit, 30 days, so it expires about Dec 25).

## Status

| Piece | State |
|---|---|
| Pollers (NYISO 5 min, EIA hourly) → GCS + Pub/Sub | live since Nov 16/17, 0 failures |
| volume-sync (Pub/Sub events → Databricks Volume; hourly reconcile; Gold exports → GCS) | live Nov 25 |
| Databricks Silver/Gold live job (`gridwatch-stream`, Asset Bundle) | deployed Nov 25, first runs |
| History backfill (Cloud Run `backfill`, 4 executions) | running Nov 25 |
| Reference data + Cloud SQL SCD2 (`gridwatch-ref`) | built; instance being created Nov 25 |
| Batch Bronze → Silver → Gold + EDA (`gridwatch-batch`) | in progress |
| Snowflake star, loads, reconciliation | code in progress; account exists |
| Streamlit in Snowflake + MCP server | code in progress |
| GitHub Actions deploy (WIF) | written; needs one WIF setup run |

## Remaining work, by day

| Day | Work |
|---|---|
| Wed 11/25 | Live job verified on real files. Backfill landed. Cloud SQL seeded and exported. Snowflake bootstrap. |
| Thu 11/26 | History Silver/Gold on Databricks. Snowflake deploy + first loads from `exports/`. Weather day 2. |
| Fri 11/27 | Facts loaded with reconciliation green. Streamlit deployed in Snowflake. MCP registered in Claude. CD (WIF) on. |
| Sat 11/28 | Q1–Q4 numbers checked by hand. EDA evidence in `docs/evidence/`. Weather day 3 (Q2 complete). |
| Sun 11/29 | Q4 alerts tuned on real norms. Teardown script covers every service. Evidence export covers Databricks and Snowflake. |
| Mon 11/30 | End-to-end freeze candidate. README with architecture and redeploy steps. **~80 % mark: hand-off list below.** |
| Tue 12/1 – Thu 12/3 | Teammates take the hand-off items. Bug fixes. One full dry run of the demo. |
| Fri 12/4 – Sat 12/5 | Buffer. Recording starts Dec 5. |

## Hand-off (the last ~20 %)

None of these blocks the pipeline:

- **Final deck and speaker scripts.** About 15 minutes in total; every member presents the stage they own.
- **Findings storyline** for Q1–Q4 from the Streamlit pages, plus screenshots in `docs/evidence/`.
- **Streamlit polish:** chart styling, wording, an About page review.
- **Extra analysis:** a Q3 node-level deep dive and more EDA charts.
- **Documentation:** README polish, an architecture diagram, a data dictionary from `docs/interfaces.md`.
- **Optional:** a live NWS observation poller for the Q4 panel.

## Cloud resources and cost (all on trial credit)

| Resource | Cost |
|---|---|
| Cloud Run jobs + 3 Scheduler jobs + Pub/Sub + Secret Manager | within or near the free tier, about $2–3 in November |
| GCS (stream + backfill, ~10 GB) | about $0.20/month |
| Cloud SQL `db-f1-micro` | about $0.55/day running. Stop when idle: `gcloud sql instances patch gridwatch-ref --activation-policy=NEVER` |
| Snowflake XSMALL, `AUTO_SUSPEND=60`, resource monitor | about $1–5/day of the $400 credit |
| Databricks Free Edition | free (serverless usage limits apply) |
