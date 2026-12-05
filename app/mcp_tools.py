"""The six read-only GridWatch tools, as plain Python (no MCP import here).

mcp_server.py wraps these as MCP tools; tests call them directly with a fake or demo backend.
Every tool returns a JSON-able dict with the same keys:
  tool, args (after validation), columns, rows (list of dicts), row_count, truncated,
  row_meaning (what ONE row is), notes, and for run_readonly_sql the sql that actually ran.

Safety: arguments are validated against allow-lists and passed as typed binds to the registered
SQL files in app/sql; only run_readonly_sql takes free text, and it goes through sql_guard.
The Snowflake role is GRIDWATCH_RO (SELECT only) on top of that.
"""

from __future__ import annotations

import datetime as dt
import decimal
import math
import re
from typing import Any

import db as dbmod
import pandas as pd
import queries
import sql_guard
from dw_schema import GRAIN, METRICS, SEASONS, TABLES, TEMP_REGIMES

MAX_CELL_CHARS = 500
# Rows are cut once their text passes this; the JSON the client receives is ~1.5x as long, so
# a result stays well under the tool-result limit of the Claude clients (~25k tokens).
MAX_RESULT_CHARS = 20_000
LIVE_ALERT_ROWS = 40  # flagged hours listed by live_alerts; by_entity still counts them all
_LIVE_ALERT_COLUMNS = [
    "SEVERITY", "ENTITY_TYPE", "ENTITY", "ENTITY_NAME", "HOUR_START_UTC", "ABS_PCT_ERROR",
    "NORM_P90", "RATIO", "TEMP_ACTUAL_F", "REGIME_LABEL",
]  # fmt: skip
MAX_TOP = 60


class ToolInputError(ValueError):
    """An argument failed validation; the message says what is allowed."""


# ---------------------------------------------------------------------------- helpers
def _jsonable(v: Any) -> Any:
    if v is None:
        return None
    if isinstance(v, float | decimal.Decimal):
        f = float(v)
        return None if math.isnan(f) or math.isinf(f) else round(f, 6)
    if isinstance(v, pd.Timestamp):
        return None if pd.isna(v) else v.isoformat()
    if isinstance(v, dt.date | dt.datetime):
        return v.isoformat()
    if hasattr(v, "item"):  # numpy scalar
        return _jsonable(v.item())
    if v is pd.NA or v is pd.NaT:
        return None
    if isinstance(v, str) and len(v) > MAX_CELL_CHARS:
        return v[:MAX_CELL_CHARS] + "..."
    return v


def _result(
    tool: str,
    args: dict,
    df: pd.DataFrame,
    row_meaning: str,
    notes=None,
    max_rows: int | None = None,
    **extra,
) -> dict:
    notes = list(notes or [])
    truncated = False
    if max_rows is not None and len(df) > max_rows:
        df, truncated = df.head(max_rows), True
    rows = [{k: _jsonable(v) for k, v in r.items()} for r in df.to_dict("records")]
    size = 0
    for i, r in enumerate(rows):
        size += len(str(r))
        if size > MAX_RESULT_CHARS:
            rows, truncated = rows[:i], True
            notes.append(f"result cut to {i} rows to stay under {MAX_RESULT_CHARS} characters")
            break
    return {
        "tool": tool,
        "args": args,
        "columns": list(df.columns),
        "rows": rows,
        "row_count": len(rows),
        "truncated": truncated,
        "row_meaning": row_meaning,
        "notes": notes,
        **extra,
    }


def _db(db):
    return db or dbmod.get_db()


def _int(value, name: str, lo: int, hi: int, default: int | None = None) -> int | None:
    if value in (None, ""):
        return default
    try:
        v = int(value)
    except (TypeError, ValueError):
        raise ToolInputError(f"{name} must be a whole number {lo}..{hi}, got {value!r}") from None
    if not lo <= v <= hi:
        raise ToolInputError(f"{name} must be between {lo} and {hi}, got {v}")
    return v


def _season(value) -> str | None:
    if value in (None, "", "all"):
        return None
    v = str(value).strip().lower()
    aliases = {"autumn": "fall", "djf": "winter", "mam": "spring", "jja": "summer", "son": "fall"}
    v = aliases.get(v, v)
    if v not in SEASONS:
        raise ToolInputError(f"season must be one of {', '.join(SEASONS)}; got {value!r}")
    return v


def _regime(value) -> int | None:
    """1-7, or a label like '65-80F' / '>=90F' / '<20F'."""
    if value in (None, "", "all"):
        return None
    if isinstance(value, int) or str(value).strip().isdigit():
        return _int(value, "regime", 1, 7)
    v = str(value).strip().upper().replace(" ", "").replace("°", "")
    for key, label, _lo, _hi in TEMP_REGIMES:
        if v in (label.upper(), label.upper().rstrip("F")):
            return key
    labels = ", ".join(f"{k}={label}" for k, label, *_ in TEMP_REGIMES)
    raise ToolInputError(f"regime must be 1-7 or a label ({labels}); got {value!r}")


def _date(value, name: str) -> str | None:
    if value in (None, ""):
        return None
    try:
        return dt.date.fromisoformat(str(value).strip()).isoformat()
    except ValueError:
        raise ToolInputError(f"{name} must be a date YYYY-MM-DD, got {value!r}") from None


_BA_RE = re.compile(r"^[A-Z0-9]{2,6}$")


def _ba_code(value, db) -> str:
    v = str(value or "").strip().upper()
    if not _BA_RE.match(v):
        raise ToolInputError(f"ba_code must be an EIA code like NYIS, ERCO, CISO; got {value!r}")
    known = set(db.query("list_bas")["BA_CODE"])
    if v not in known:
        hint = ", ".join(sorted(known)[:80])
        raise ToolInputError(f"unknown ba_code {v}. Known codes: {hint}")
    return v


# ---------------------------------------------------------------------------- tools
def list_balancing_authorities(db=None) -> dict:
    d = _db(db)
    df = d.query("list_bas")
    return _result(
        "list_balancing_authorities",
        {},
        df,
        "one balancing authority (latest DIM_BA version) with its hourly coverage",
        notes=[
            "DQ_SUSPECT BAs have a persistent bias > 10 % and are excluded from rankings.",
            "EIA regional totals (US48, NY, TEX, ...) are not BAs and are not listed.",
            "IS_RETIRED BAs no longer report (no current DIM_BA version); their history stays.",
        ],
    )


def top_misses(
    season=None,
    local_hour=None,
    regime=None,
    limit: int = 10,
    start_date=None,
    end_date=None,
    db=None,
) -> dict:
    d = _db(db)
    args = {
        "season": _season(season),
        "local_hour": _int(local_hour, "local_hour", 0, 23),
        "regime_key": _regime(regime),
        "start_date": _date(start_date, "start_date") or queries.FULL_START,
        "end_date": _date(end_date, "end_date") or queries.FULL_END,
    }
    n = _int(limit, "limit", 1, MAX_TOP, default=10)
    min_hours = 500 if args["local_hour"] is None and args["regime_key"] is None else 50
    df = d.query("q1_ba_ranking", **args, min_hours=min_hours)
    notes = [
        "MEDIAN_APE, P90_APE, MAPE are fractions (0.05 = 5 %); ranked by MEDIAN_APE, worst first.",
        "Outlier hours (APE > 50 %) and dq_suspect BAs are excluded.",
        f"A BA needs at least {min_hours} matching hours to be ranked.",
    ]
    if df.empty:
        notes.append("No BA matched: NO DATA for these filters (not zero error).")
    return _result(
        "top_misses",
        {**args, "limit": n},
        df,
        "one BA: its day-ahead forecast error over the matching hours, with ranks",
        notes,
        max_rows=n,
    )


def ba_profile(ba_code: str, db=None) -> dict:
    d = _db(db)
    code = _ba_code(ba_code, d)
    bas = d.query("list_bas")
    info = bas[bas["BA_CODE"] == code]
    seasons = d.query("ba_profile", ba_code=code)
    out = _result(
        "ba_profile",
        {"ba_code": code},
        seasons,
        "one season of this BA (season = 'all' is the whole history)",
        notes=["Error columns are fractions; BIAS_PCT > 0 means over-forecast."],
    )
    out["ba"] = {k: _jsonable(v) for k, v in info.iloc[0].items()} if len(info) else {}
    return out


def live_alerts(hours: int = 48, db=None) -> dict:
    d = _db(db)
    h = _int(hours, "hours", 1, 24 * 14, default=48)
    df = d.query("q4_alerts", hours=h)
    notes = [
        "Each row is a flagged hour: its abs % error exceeded that BA's or zone's p90 norm for the "
        "same month and local hour. RATIO = error / norm.",
        "Live hours carry no temperature yet (there is no live weather feed), so TEMP_ACTUAL_F "
        "and the regime are empty and the norm is the all-weather one (REGIME_KEY 0) for that "
        "month and hour; weather-matched norms apply to historical hours only.",
        f"SEVERITY: 'alert' when RATIO >= {queries.ALERT_RATIO}, else 'elevated' (above the norm "
        "but less clearly). Lead with the alerts.",
        "The window ends at the newest alert in the warehouse, not the wall clock (the live "
        "stream may be shut down after the recorded demo).",
        f"rows: up to {LIVE_ALERT_ROWS} flagged hours, alerts first, newest first; by_entity "
        "counts every flagged hour in the window.",
    ]
    summary = []
    if len(df):
        sev = df["SEVERITY"]
        g = (
            df.assign(IS_ALERT=sev == "alert", IS_ELEVATED=sev == "elevated")
            .groupby(["ENTITY_TYPE", "ENTITY"])
            .agg(
                N_ALERTS=("IS_ALERT", "sum"),
                N_ELEVATED=("IS_ELEVATED", "sum"),
                MAX_RATIO=("RATIO", "max"),
            )
        )
        g = g.reset_index().sort_values(["N_ALERTS", "MAX_RATIO"], ascending=False)
        summary = [{k: _jsonable(v) for k, v in r.items()} for r in g.to_dict("records")]
    else:
        notes.append("No flagged hours in the window.")
    if len(df):  # alerts first, then elevated; newest hour and biggest ratio first within each
        df = df.assign(_TIER=(df["SEVERITY"] != "alert").astype(int))
        df = df.sort_values(["_TIER", "HOUR_START_UTC", "RATIO"], ascending=[True, False, False])
        df = df[[c for c in _LIVE_ALERT_COLUMNS if c in df.columns]]
    n_flagged = len(df)
    out = _result("live_alerts", {"hours": h}, df, "one flagged entity-hour", notes,
                  max_rows=LIVE_ALERT_ROWS)  # fmt: skip
    out["n_flagged_hours"] = n_flagged
    out["by_entity"] = summary
    return out


_METRIC_ALIASES = {
    "ape": "abs_pct_error",
    "mape": "abs_pct_error",
    "error": "error_mw",
    "miss": "norm_p90",
    "norm": "norm_p90",
    "p90": "norm_p90",
    "alert": "live_alert",
    "alerts": "live_alert",
    "outlier": "is_outlier",
    "dq": "dq_suspect",
    "bias": "bias_pct",
    "temperature_error": "temp_error_f",
    "temp_error": "temp_error_f",
    "regime": "regime_key",
    "temperature_regime": "regime_key",
    "cost": "miss_cost_usd",
    "price_gap": "rt_minus_da",
    "time": "hour_start_utc",
}


def explain_metric(name: str) -> dict:
    key = re.sub(r"[^a-z0-9_]+", "_", str(name or "").strip().lower()).strip("_")
    key = _METRIC_ALIASES.get(key, key)
    if key not in METRICS:
        return {
            "tool": "explain_metric",
            "args": {"name": name},
            "found": False,
            "available": sorted(METRICS),
            "notes": ["Unknown metric; pick one of 'available'."],
        }
    return {
        "tool": "explain_metric",
        "args": {"name": name},
        "found": True,
        "metric": key,
        "definition": METRICS[key],
    }


def run_readonly_sql(sql: str, limit: int = sql_guard.DEFAULT_LIMIT, db=None) -> dict:
    try:
        safe, effective = sql_guard.guard(sql, limit)
    except sql_guard.UnsafeSQL as e:
        raise ToolInputError(f"rejected: {e}") from None
    df = _db(db).sql(safe)
    return _result(
        "run_readonly_sql",
        {"limit": effective},
        df,
        "one row of your query",
        notes=[f"At most {effective} rows; LIMIT is enforced by the server."],
        max_rows=effective,
        sql=safe,
    )


def schema_summary() -> str:
    """Tables and grains, for the server instructions."""
    lines = [f"- GRIDWATCH.{t}: {GRAIN[t]}. Columns: {', '.join(c)}" for t, c in TABLES.items()]
    return "\n".join(lines)
