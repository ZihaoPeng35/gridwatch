"""GridWatch MCP server (stdio): read-only tools over the Snowflake star GRIDWATCH.DW.

Run:       python app/mcp_server.py                 (GRIDWATCH_DEMO=1 for synthetic data)
Register:  claude mcp add gridwatch -- <python> <repo>/app/mcp_server.py   (see app/README.md)

The logic and validation live in mcp_tools.py (shared with the tests); this file only gives each
tool the name, typed signature and docstring a model reads when it picks a tool. Connection:
db.get_db() -> role GRIDWATCH_RO, warehouse GRIDWATCH_WH, credentials from env / config.toml.
"""

from __future__ import annotations

import functools
import sys
from pathlib import Path
from typing import Literal

sys.path.insert(0, str(Path(__file__).resolve().parent))  # sibling modules when run as a script

import mcp_tools as t  # noqa: E402
from mcp.server.mcpserver import MCPServer  # noqa: E402
from mcp.server.mcpserver.exceptions import ToolError  # noqa: E402
from mcp.types import ToolAnnotations  # noqa: E402

Season = Literal["winter", "spring", "summer", "fall"]
READ_ONLY = ToolAnnotations(readOnlyHint=True, idempotentHint=True, openWorldHint=False)

mcp = MCPServer(
    name="gridwatch",
    instructions=(
        "GridWatch measures how far U.S. balancing authorities' (BAs') day-ahead electricity "
        "demand forecasts miss actual demand (EIA-930, 2015-2026), why (temperature-forecast "
        "error, 2021+), what misses cost in New York (NYISO day-ahead vs real-time prices) and "
        "flags live misses. Errors are fractions (0.05 = 5 %); error_mw = forecast - demand. "
        "Use explain_metric for any definition before interpreting a number, "
        "list_balancing_authorities for valid BA codes, and the specific tools before "
        "run_readonly_sql. All access is read-only. Cite 'Source: U.S. Energy Information "
        "Administration' for EIA numbers and NYISO for New York zone and price numbers.\n"
        "Warehouse tables (for run_readonly_sql):\n" + t.schema_summary()
    ),
)


def _checked(fn):
    """Validation errors become ToolError so the model sees why and can retry correctly."""

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except t.ToolInputError as e:
            raise ToolError(str(e)) from e

    return wrapper


@mcp.tool(annotations=READ_ONLY)
@_checked
def list_balancing_authorities() -> dict:
    """List every balancing authority (BA) in the warehouse: code, name, EIA region, time zone,
    hours of data, first/last hour and the dq_suspect flag. Use it to find a BA code (e.g.
    "New York" -> NYIS, "Texas" -> ERCO) before calling ba_profile. Takes no arguments."""
    return t.list_balancing_authorities()


@mcp.tool(annotations=READ_ONLY)
@_checked
def top_misses(
    season: Season | None = None,
    local_hour: int | None = None,
    regime: str | None = None,
    limit: int = 10,
    start_date: str | None = None,
    end_date: str | None = None,
) -> dict:
    """Rank BAs by how much their day-ahead demand forecast misses (median and p90 of the hourly
    absolute % error, outliers and dq_suspect BAs excluded), worst first. This answers "which BAs
    miss most", optionally narrowed to "in summer", "at 5 pm local time", "on very hot hours".

    Args:
        season: winter (DJF), spring (MAM), summer (JJA) or fall (SON), by local date. Optional.
        local_hour: 0-23, the BA's local hour of the hour start (17 = 5-6 pm). Optional.
        regime: temperature regime 1-7 or its label: <20F, 20-35F, 35-50F, 50-65F, 65-80F,
            80-90F, >=90F (actual temperature of the hour). Optional.
        limit: how many BAs to return, 1-60.
        start_date / end_date: local dates YYYY-MM-DD; default 2015-07-01 .. 2026-12-31.
    """
    return t.top_misses(season, local_hour, regime, limit, start_date, end_date)


@mcp.tool(annotations=READ_ONLY)
@_checked
def ba_profile(ba_code: str) -> dict:
    """Profile one BA: its attributes plus error statistics overall and per season (hours,
    share without a forecast, outlier hours, MAPE, median, p90, bias, worst local hour).

    Args:
        ba_code: EIA balancing authority code, e.g. NYIS, ERCO, CISO, PJM, MISO. Use
            list_balancing_authorities if unsure.
    """
    return t.ba_profile(ba_code)


@mcp.tool(annotations=READ_ONLY)
@_checked
def live_alerts(hours: int = 48) -> dict:
    """The live alerts: hours in which a BA's or NYISO zone's forecast error exceeded its own
    historical p90 norm for the same month and local hour (all weather: live hours carry no
    temperature yet).
    Each hour has a SEVERITY: 'alert' at 1.5x the norm or more, else 'elevated'. Returns up to
    40 flagged hours (alerts first, newest first) and per-entity counts of all of them.

    Args:
        hours: look-back window in hours, ending at the newest alert, 1-336 (default 48).
    """
    return t.live_alerts(hours)


@mcp.tool(annotations=READ_ONLY)
@_checked
def explain_metric(name: str) -> dict:
    """Define a GridWatch metric or term exactly as the pipeline computes it: error_mw,
    abs_pct_error (APE/MAPE), is_outlier, dq_suspect, bias_pct, temp_error_f, regime_key,
    season, norm_p90 (miss hour), live_alert, rt_minus_da, miss_cost_usd, hour_start_utc.

    Args:
        name: the metric or a synonym (e.g. "mape", "norm", "cost", "regime")."""
    return t.explain_metric(name)


@mcp.tool(annotations=READ_ONLY)
@_checked
def run_readonly_sql(sql: str, limit: int = 200) -> dict:
    """Run ONE read-only Snowflake SELECT (or WITH ... SELECT) over GRIDWATCH.DW / GRIDWATCH.OPS
    when no other tool answers the question. Unqualified table names resolve to GRIDWATCH.DW.
    Rejected: more than one statement, any DDL/DML/USE/CALL/SHOW, SYSTEM$ functions, other
    databases. Comments are stripped and LIMIT is forced to at most `limit` (max 1000).
    Label facts by joining DIM_BA on BA_CODE AND IS_LATEST (one row per code, retired BAs
    included); BA_SK is the version valid at that hour. Exclude IS_OUTLIER hours and
    DQ_SUSPECT BAs when ranking errors.

    Args:
        sql: a single SELECT statement in Snowflake SQL.
        limit: maximum rows returned, 1-1000 (default 200).
    """
    return t.run_readonly_sql(sql, limit)


if __name__ == "__main__":
    mcp.run("stdio")
