"""Registry of the analysis queries in app/sql/ and the bind-variable plumbing.

Each SQL file uses named binds (`:start_date`). This module knows, per query, which binds it takes
and their defaults, and turns the named binds into what each driver wants:
- snowflake-connector (local, MCP): pyformat `%(name)s`, values escaped by the connector;
- Snowpark session.sql (Streamlit in Snowflake): literals rendered here from validated values.
Binds are found with a small tokenizer that skips string literals, comments and `::` casts, so
`'10:30'` or a `-- :name` in a comment is never treated as a bind.
"""

from __future__ import annotations

import datetime as dt
import math
import re
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path
from typing import Any

SQL_DIR = Path(__file__).resolve().parent / "sql"

FULL_START = "2015-07-01"  # first EIA-930 bulk file (2015 Jul_Dec)
FULL_END = "2026-12-31"
WEATHER_START = "2021-01-01"  # archived weather forecasts (Open-Meteo) start in 2021
# Q4 severity. The stream flags every hour whose abs % error exceeds its p90 norm: "elevated".
# At ALERT_RATIO x the norm or more it is an "alert". About 1 in 6 live BA-hours beat the p90
# norm (Nov 2026), too many to call alerts; at 1.5x it is about 1 in 13. models/snowflake/
# 06_views.sql repeats the number (views take no binds); tests check they agree.
ALERT_RATIO = 1.5


@dataclass(frozen=True)
class Query:
    name: str
    file: str
    title: str
    defaults: dict[str, Any] = field(default_factory=dict)
    ttl: int = 3600  # seconds the app caches the result


_Q = [
    Query(
        "q1_ba_ranking",
        "q1_ba_ranking.sql",
        "BA ranking by median / p90 abs % error",
        {
            "start_date": FULL_START,
            "end_date": FULL_END,
            "season": None,
            "local_hour": None,
            "regime_key": None,
            "min_hours": 500,
        },
    ),
    Query(
        "q1_heatmap",
        "q1_heatmap.sql",
        "Median abs % error by season x local hour",
        {"start_date": FULL_START, "end_date": FULL_END, "regime_key": None, "ba_code": None},
    ),
    Query(
        "q1_by_regime",
        "q1_by_regime.sql",
        "Error by temperature regime x season",
        {"start_date": FULL_START, "end_date": FULL_END, "ba_code": None},
    ),
    Query(
        "q1_rolling",
        "q1_rolling.sql",
        "Rolling 30-day and 12-month MAPE for one BA",
        {"ba_code": "NYIS", "start_date": FULL_START, "end_date": FULL_END},
    ),
    Query(
        "q1_ny_zones",
        "q1_ny_zones.sql",
        "NYISO zones vs NYISO system (EIA NYIS)",
        {"start_date": FULL_START, "end_date": FULL_END},
    ),
    Query(
        "q2_temp_bins",
        "q2_temp_bins.sql",
        "Load miss by size of the temperature-forecast miss",
        {"start_date": WEATHER_START, "end_date": FULL_END, "ba_code": None, "season": None},
    ),
    Query(
        "q2_ba_regression",
        "q2_ba_regression.sql",
        "Per-BA regression of load miss on temperature miss",
        {"start_date": WEATHER_START, "end_date": FULL_END, "season": None, "min_hours": 500},
    ),
    Query(
        "q2_miss_hours",
        "q2_miss_hours.sql",
        "Miss hours (above p90 norm) vs temperature error",
        {
            "start_date": WEATHER_START,
            "end_date": FULL_END,
            "big_temp_err_f": 4.0,
            "min_hours": 500,
        },
    ),
    Query(
        "q3_zone_cost",
        "q3_zone_cost.sql",
        "DA vs RT price gap in miss hours, by NYISO zone",
        {"start_date": FULL_START, "end_date": FULL_END},
    ),
    Query(
        "q3_node_cost",
        "q3_node_cost.sql",
        "Price nodes that move most in NY miss hours",
        {"start_date": FULL_START, "end_date": FULL_END, "limit_nodes": 25},
    ),
    Query(
        "q4_live",
        "q4_live.sql",
        "Last hours: actual vs forecast vs norm",
        {"hours": 48, "entity_type": None, "alert_ratio": ALERT_RATIO},
        ttl=120,
    ),
    Query(
        "q4_alerts",
        "q4_alerts.sql",
        "Live alerts and elevated hours",
        {"hours": 48, "alert_ratio": ALERT_RATIO},
        ttl=120,
    ),
    Query(
        "overview_kpis",
        "overview_kpis.sql",
        "Headline numbers",
        {"alert_ratio": ALERT_RATIO},
        ttl=300,
    ),  # fmt: skip
    Query("overview_by_year", "overview_by_year.sql", "Error by year"),
    Query("list_bas", "list_bas.sql", "Balancing authorities"),
    Query("ba_profile", "ba_profile.sql", "One BA by season", {"ba_code": "NYIS"}),
    Query("check_rows_per_year", "checks/rows_per_year.sql", "Rows per year vs possible"),
    Query("check_null_shares", "checks/null_shares.sql", "Null and flag shares"),
    Query(
        "check_region_day_sum",
        "checks/region_day_sum.sql",
        "Demand per region-day vs expected hours and the week before",
        {"check_date": None},
    ),
    Query(
        "check_eia_vs_nyiso_day",
        "checks/eia_vs_nyiso_day.sql",
        "EIA NYIS vs sum of NYISO zones, per day",
        {"start_date": None, "end_date": None},
    ),
    Query(
        "check_example_hour",
        "checks/example_hour.sql",
        "One hand-checkable hour",
        {"ba_code": "NYIS", "hour_start_utc": None},
    ),
    Query("check_temp_sources", "checks/temp_sources.sql", "Station vs ERA5 temperature, per BA"),
    Query("check_key_uniqueness", "checks/key_uniqueness.sql", "Keys and SCD2 joins"),
    Query("check_reconciliation", "checks/reconciliation.sql", "Source vs warehouse (stage 3)"),
    Query(
        "check_stream_batches",
        "checks/stream_batches.sql",
        "Stream micro-batches per hour",
        {"hours": 48},
        ttl=120,
    ),
    Query(
        "pipeline_status",
        "checks/pipeline_status.sql",
        "Pipeline status: the newest activity of each stage",
        ttl=120,
    ),
]
QUERIES: dict[str, Query] = {q.name: q for q in _Q}

_TOKEN = re.compile(r"'(?:[^']|'')*'|--[^\n]*|/\*.*?\*/|::|:([A-Za-z_][A-Za-z0-9_]*)", re.S)


@cache
def sql_text(name: str) -> str:
    return (SQL_DIR / QUERIES[name].file).read_text(encoding="utf-8")


def bind_names(sql: str) -> list[str]:
    """Distinct bind names in order of first use."""
    seen: list[str] = []
    for m in _TOKEN.finditer(sql):
        if m.group(1) and m.group(1) not in seen:
            seen.append(m.group(1))
    return seen


def params_for(name: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    """Defaults overlaid with `params`; unknown names are an error (catches typos)."""
    q = QUERIES[name]
    params = params or {}
    unknown = set(params) - set(q.defaults)
    if unknown:
        raise KeyError(f"{name} takes {sorted(q.defaults)}; unknown {sorted(unknown)}")
    return {**q.defaults, **params}


def to_pyformat(sql: str) -> str:
    """`:name` -> `%(name)s`, and a literal `%` -> `%%` (the connector interpolates with %)."""
    out, pos = [], 0
    for m in _TOKEN.finditer(sql):
        out.append(sql[pos : m.start()].replace("%", "%%"))
        out.append(f"%({m.group(1)})s" if m.group(1) else m.group(0).replace("%", "%%"))
        pos = m.end()
    out.append(sql[pos:].replace("%", "%%"))
    return "".join(out)


def literal(value: Any) -> str:
    """A Snowflake SQL literal for a validated Python value."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"non-finite bind value {value!r}")
        return repr(value)
    if isinstance(value, dt.datetime):
        value = value.strftime("%Y-%m-%d %H:%M:%S")
    elif isinstance(value, dt.date):
        value = value.isoformat()
    if isinstance(value, str):
        return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"
    raise TypeError(f"unsupported bind type {type(value).__name__}")


def render_literals(sql: str, params: dict[str, Any]) -> str:
    """Inline the binds as literals (Snowpark path). Missing bind -> KeyError."""
    out, pos = [], 0
    for m in _TOKEN.finditer(sql):
        out.append(sql[pos : m.start()])
        out.append(literal(params[m.group(1)]) if m.group(1) else m.group(0))
        pos = m.end()
    out.append(sql[pos:])
    return "".join(out)
