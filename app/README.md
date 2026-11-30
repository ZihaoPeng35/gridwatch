# GridWatch serving layer (`app/`)

Stage 4: the analysis SQL, the Streamlit app and the MCP server, all on the Snowflake star
`GRIDWATCH.DW` (DDL in `models/snowflake/`, contract in `docs/interfaces.md`).

| File | Job |
|---|---|
| `sql/q1_*.sql` ... `sql/q4_*.sql` | The business questions. Each file says its grain, its binds and why it is correct |
| `sql/checks/*.sql` | "Prove the numbers": keys and SCD2 joins, rows per year, null shares, EIA vs NYISO per day, region-day sums, one hand-checkable hour, reconciliation, stream health |
| `queries.py` | Registry of the SQL files (binds and defaults) and the bind plumbing |
| `db.py` | The only data access: Snowpark session (SiS), snowflake-connector (local / MCP) or demo data |
| `streamlit_app.py` | Pages: Overview, Pipeline status (each stage's newest activity, source to app), Q1 Where & when, Q2 Why, Q3 Cost, Q4 Live panel, Data checks, About |
| `mcp_server.py`, `mcp_tools.py`, `sql_guard.py` | MCP server (stdio) with six read-only tools |
| `demo_data.py` | Synthetic data with the contract columns, for tests and `GRIDWATCH_DEMO=1` |
| `dw_schema.py` | Contract tables/columns and metric definitions (tests check it against the DDL) |
| `snowflake.yml`, `environment.yml` | `snow streamlit deploy` into `GRIDWATCH.DW` on `GRIDWATCH_WH` |

The queries read the base tables (facts + `DIM_BA`, `DIM_DATE`, `DIM_TEMP_REGIME`,
`DIM_PRICE_NODE`) and `DW.BA_ERROR_NORM`, so the joins, window functions and percentiles are
visible in one file. They agree with the views in `models/snowflake/06_views.sql`. For example,
`q4_live.sql` uses the same norm table and the same "window ends at the newest data" rule as
`DW.V_LIVE_PANEL`, and it also adds norms for the NYISO zones.

## Run it

All commands are run from the repository root. Dependencies are in `pyproject.toml`
(`pip install -e ".[snowflake,app]"`).

**Demo (no Snowflake):**

```bash
GRIDWATCH_DEMO=1 .venv/Scripts/python.exe -m streamlit run app/streamlit_app.py
```

**Locally against Snowflake** as the read-only role. Use key-pair auth from env:

```bash
export SNOWFLAKE_ACCOUNT=...              # account identifier, never committed
export SNOWFLAKE_USER=GRIDWATCH_RO_SVC
export SNOWFLAKE_PRIVATE_KEY_PATH=~/.snowflake/gridwatch_ro.p8
export SNOWFLAKE_PRIVATE_KEY_PASSPHRASE=...   # only if the key is encrypted
export SNOWFLAKE_ROLE=GRIDWATCH_RO            # default
export SNOWFLAKE_WAREHOUSE=GRIDWATCH_WH       # default
.venv/Scripts/python.exe -m streamlit run app/streamlit_app.py
```

Or name a connection from `~/.snowflake/config.toml` with `SNOWFLAKE_CONNECTION=gridwatch_ro`.

**Streamlit in Snowflake.** Run this from `app/` with a role that can create Streamlit objects
in `GRIDWATCH.DW` (the loader role):

```bash
cd app
snow streamlit deploy gridwatch_app --replace --connection <loader-connection>
```

Then run `GRANT USAGE ON STREAMLIT GRIDWATCH.DW.GRIDWATCH_APP TO ROLE GRIDWATCH_RO;`. In SiS the
app runs with its owner's rights on `GRIDWATCH_WH`. The code itself only reads.

Results are cached with `st.cache_data`: 1 h for history and 2 min for the live panel. The live
panel re-runs every 5 minutes through `st.fragment(run_every=...)` when the Streamlit version
has it. Otherwise it shows a "Refresh now" button.

## MCP server (Claude over the warehouse)

Six tools, all read-only:

| Tool | What it returns |
|---|---|
| `list_balancing_authorities` | Valid BA codes with their coverage and dq_suspect flag |
| `top_misses(season?, local_hour?, regime?, limit)` | Q1 ranking, worst first |
| `ba_profile(ba_code)` | One BA, overall and by season |
| `live_alerts(hours=48)` | Q4 alerts and a count per entity |
| `explain_metric(name)` | Contract definitions (error sign, APE, norms, cost, ...) |
| `run_readonly_sql(sql, limit=200)` | One guarded SELECT over `GRIDWATCH.DW` / `OPS` |

The server has three layers of protection:

- **Snowflake role.** The connection uses the role `GRIDWATCH_RO`, which has SELECT and USAGE
  only.
- **Typed arguments.** Tool arguments are validated against allow-lists and passed as binds to
  the registered SQL files.
- **SQL guard.** `sql_guard.py` checks the free-text SQL. It accepts exactly one statement, and
  that statement must be a SELECT or WITH query. It rejects DDL, DML, USE, CALL, SHOW,
  `SYSTEM$` functions and other databases or schemas. It strips comments, forces the LIMIT to at
  most 1000 rows and truncates long results.

**Claude Code:**

```bash
claude mcp add gridwatch -e SNOWFLAKE_CONNECTION=gridwatch_ro -- <repo>/.venv/Scripts/python.exe <repo>/app/mcp_server.py
# try it without Snowflake:
claude mcp add gridwatch-demo -e GRIDWATCH_DEMO=1 -- <repo>/.venv/Scripts/python.exe <repo>/app/mcp_server.py
```

**Claude Desktop.** Add this to `claude_desktop_config.json`:

```json
{
  "mcpServers": {
    "gridwatch": {
      "command": "<repo>/.venv/Scripts/python.exe",
      "args": ["<repo>/app/mcp_server.py"],
      "env": { "SNOWFLAKE_CONNECTION": "gridwatch_ro" }
    }
  }
}
```

Example questions:

1. "Which balancing authorities miss their day-ahead forecast most in summer afternoons
   (local hour 17)?"
2. "How does NYIS compare with ERCO? Profile both and tell me which season is worst for each."
3. "What is a 'miss hour' in GridWatch, and how is the cost of a miss estimated?"
4. "Which BAs or NYISO zones raised live alerts in the last 24 hours, and how far above their
   norm were they?"
5. "Using SQL, what share of FACT_BA_HOUR hours are outliers per year since 2019?"

## Tests

```bash
.venv/Scripts/python.exe -m pytest tests/test_app.py
```

The tests cover these points:

- Every SQL file parses (sqlglot, Snowflake dialect), is registered and has a documented header.
- Every SQL file uses only contract tables and columns.
- `dw_schema.py` matches `models/snowflake/0[23]_*.sql`.
- Binds match the registry.
- The guard rejects DDL, DML, multi-statement and comment tricks, and it enforces LIMIT.
- The MCP tools validate their input against a fake backend, and the server registers six
  read-only tools.
- The connector and Snowpark backends render binds correctly.
- The demo query outputs have the same columns as the SQL.
- The Streamlit app runs headless on every page in demo mode.

## Attribution

- Source: U.S. Energy Information Administration (EIA-930).
- NYISO public market data. It is used academically with attribution, and raw files are not
  redistributed.
- Weather: Open-Meteo (CC BY 4.0) and NOAA ISD-Lite (public domain).
- Population weights: U.S. Census Bureau.
