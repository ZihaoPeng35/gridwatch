"""GridWatch: when, where and in what weather do day-ahead load forecasts miss, and what does a
miss cost? Streamlit on the Snowflake star GRIDWATCH.DW.

Runs in three places with the same code (data access is in db.py):
- Streamlit in Snowflake (snow streamlit deploy, see snowflake.yml): the active Snowpark session.
- Locally: `streamlit run app/streamlit_app.py` with SNOWFLAKE_* env vars (key-pair) or
  SNOWFLAKE_CONNECTION, role GRIDWATCH_RO.
- Demo: GRIDWATCH_DEMO=1 uses synthetic data (demo_data.py), no Snowflake needed.
Every number on a page comes from a SQL file in app/sql; each page shows the SQL it ran.
Uses only Streamlit/Altair APIs that also exist in the older versions SiS ships.
"""

from __future__ import annotations

import datetime as dt
import inspect
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import altair as alt  # noqa: E402
import db as dbmod  # noqa: E402
import pandas as pd  # noqa: E402
import queries  # noqa: E402
import streamlit as st  # noqa: E402
from dw_schema import GRAIN, METRICS, SEASONS, TABLES, TEMP_REGIMES  # noqa: E402

st.set_page_config(page_title="GridWatch", layout="wide")

PAGES = [
    "Overview",
    "Pipeline status",
    "Q1 Where & when",
    "Q2 Why",
    "Q3 Cost",
    "Q4 Live panel",
    "Data checks",
    "About",
]
SEASON_ORDER = list(SEASONS)
REGIME_LABELS = {k: label for k, label, *_ in TEMP_REGIMES}
ATTRIBUTION = (
    "Source: U.S. Energy Information Administration (EIA-930). NYISO public market data. "
    "Weather: Open-Meteo (CC BY 4.0). Population weights: U.S. Census Bureau."
)
PIPELINE = [
    (
        "Ingest",
        "Cloud Run pollers on Cloud Scheduler",
        "Fetch NYISO every 5 min and EIA-930 hourly, validate, retry with backoff",
    ),
    (
        "Land",
        "Cloud Storage + Pub/Sub",
        "Raw files with idempotent names; one Pub/Sub event per landed batch",
    ),
    (
        "Transform",
        "Databricks Auto Loader + Structured Streaming",
        "availableNow, checkpointed; MERGE into Bronze / Silver / Gold Delta",
    ),
    (
        "Operational store",
        "Cloud SQL (PostgreSQL)",
        "Reference data (BAs, zones, nodes, weather points) with SCD2",
    ),
    (
        "Warehouse",
        "Snowflake star GRIDWATCH.DW",
        "Dimensional model, idempotent MERGE loads, hourly task",
    ),
    ("Serve", "Streamlit (this app) + Claude over an MCP server", "Q1-Q4, data checks, live panel"),
    (
        "Deploy",
        "Docker + GitHub Actions",
        "Container images; CI runs lint and tests, then deploys the Cloud Run jobs",
    ),
]
TEAM = [
    ("Edgar Peng", "1. Real-time streaming"),
    ("Lewen Shen", "2. Historical batch & lakehouse"),
    ("Wenyu Shi", "3. Operational store & dimensional model"),
    ("Xuefei Zhong", "4. Analytics & serving"),
]
# Column notes for the data dictionary: the metric definitions in dw_schema.METRICS (keyed by the
# lower-case column name) plus the notes dw_schema keeps as comments and the SCD2 columns.
_COLUMN_NOTES = {
    "VALID_FROM": "SCD2: start of this version's validity",
    "VALID_TO": "SCD2: end of this version's validity (open for the current version)",
    "IS_CURRENT": "SCD2: TRUE for the version valid today",
    "IS_LATEST": "Newest version per BA_CODE, also for a retired BA (no IS_CURRENT row)",
    "DOW": "ISO day of week: 1 = Monday ... 7 = Sunday",
    "NORM_P90": METRICS["norm_p90"],
    "P90_ABS_PCT_ERROR": METRICS["norm_p90"],
}


def column_note(col: str) -> str:
    if col in _COLUMN_NOTES:
        return _COLUMN_NOTES[col]
    return METRICS.get(col.lower(), "")


# ---------------------------------------------------------------------------- data access
def _run(name: str, params: dict) -> pd.DataFrame:
    return dbmod.get_db().query(name, **params)


@st.cache_data(ttl=3600, show_spinner=False)
def _cached(name: str, items: tuple) -> pd.DataFrame:
    return _run(name, dict(items))


@st.cache_data(ttl=120, show_spinner=False)
def _cached_live(name: str, items: tuple) -> pd.DataFrame:
    return _run(name, dict(items))


def load(name: str, **params) -> pd.DataFrame | None:
    """Run a registered query (cached). On failure show the error and return None."""
    fn = _cached_live if queries.QUERIES[name].ttl <= 300 else _cached
    try:
        return fn(name, tuple(sorted(params.items())))
    except Exception as e:  # one broken query must not take the page down
        st.error(f"Query `{name}` failed: {type(e).__name__}: {e}")
        return None


def sql_expander(*names: str) -> None:
    with st.expander("SQL behind this"):
        for n in names:
            st.caption(f"app/sql/{queries.QUERIES[n].file}")
            st.code(queries.sql_text(n), language="sql")


# ---------------------------------------------------------------------------- display helpers
# Newer Streamlit sizes elements with width="stretch" and deprecates use_container_width; the
# versions SiS ships only know use_container_width. Decide once from the signatures.
_CHART_HAS_WIDTH = "width" in inspect.signature(st.altair_chart).parameters
_TABLE_STRETCHES = inspect.signature(st.dataframe).parameters.get("width") is not None and (
    inspect.signature(st.dataframe).parameters["width"].default == "stretch"
)


def show_chart(chart) -> None:
    if _CHART_HAS_WIDTH:
        st.altair_chart(chart, width="stretch")
    else:
        st.altair_chart(chart, use_container_width=True)


def show_table(df: pd.DataFrame) -> None:
    if _TABLE_STRETCHES:
        st.dataframe(df, hide_index=True)
    else:
        st.dataframe(df, use_container_width=True, hide_index=True)


def drop_empty_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Drop columns with no value in any row (e.g. live hours have no temperature yet)."""
    return df.loc[:, df.notna().any()]


def as_pct(df: pd.DataFrame, cols: list[str], digits: int = 2) -> pd.DataFrame:
    """Fractions -> percent for display (column renamed with ' %')."""
    out = df.copy()
    for c in cols:
        if c in out.columns:
            out[c] = (pd.to_numeric(out[c], errors="coerce") * 100).round(digits)
            out = out.rename(columns={c: f"{c} %"})
    return out


def fmt_ts(v) -> str:
    if v is None or (isinstance(v, float) and pd.isna(v)) or v is pd.NaT:
        return "n/a"
    try:
        return pd.Timestamp(v).strftime("%Y-%m-%d %H:%M UTC")
    except (ValueError, TypeError):
        return str(v)


def deg_f(label) -> str:
    """Warehouse band labels ('<20F', '0-1F') -> display labels ('<20 °F', '0-1 °F')."""
    s = str(label)
    return s[:-1] + " °F" if s.endswith("F") else s


def pct_text(v) -> str:
    """A value already in percent -> '4.21 %' (or 'n/a')."""
    v = pd.to_numeric(v, errors="coerce")
    return "n/a" if pd.isna(v) else f"{float(v):.2f} %"


def empty(df: pd.DataFrame | None, what: str = "No data for these filters.") -> bool:
    if df is None:
        return True
    if df.empty:
        st.info(what)
        return True
    return False


def date_range(key: str, start: str, end: str) -> tuple[str, str]:
    c1, c2 = st.columns(2)
    s = c1.date_input("From (local date)", dt.date.fromisoformat(start), key=f"{key}_from")
    e = c2.date_input("To (local date)", dt.date.fromisoformat(end), key=f"{key}_to")
    if s > e:
        st.warning("'From' is after 'To'; swapped.")
        s, e = e, s
    return s.isoformat(), e.isoformat()


def season_pick(key: str, label: str = "Season") -> str | None:
    v = st.selectbox(label, ["all", *SEASON_ORDER], key=key)
    return None if v == "all" else v


def regime_pick(key: str) -> int | None:
    opts = ["all"] + [f"{k}: {label}" for k, label in REGIME_LABELS.items()]
    v = st.selectbox(
        "Temperature regime (actual)",
        opts,
        key=key,
        format_func=lambda o: o if o == "all" else deg_f(o),
    )
    return None if v == "all" else int(v.split(":")[0])


def ba_options() -> list[str]:
    bas = load("list_bas")
    if bas is None or bas.empty:
        return ["NYIS"]
    return list(bas["BA_CODE"])


# ---------------------------------------------------------------------------- pages
def page_overview() -> None:
    st.title("GridWatch")
    st.write(
        "Every day the U.S. balancing authorities (BAs) commit power plants against a "
        "**day-ahead demand forecast**. When the weather makes that forecast miss, someone pays. "
        "GridWatch measures **where and when** forecasts miss (Q1), **why** (Q2: the weather "
        "forecast's own error), **what a miss costs** in New York (Q3), and flags misses "
        "**live** (Q4)."
    )
    k = load("overview_kpis")
    if k is not None and not k.empty:
        r = k.iloc[0]
        c = st.columns(5)
        c[0].metric("Balancing authorities", f"{int(r['N_BAS'] or 0)}")
        c[1].metric("BA-hours", f"{int(r['N_BA_HOURS'] or 0):,}")
        med = r["MEDIAN_APE"]
        c[2].metric("Median abs % error", "n/a" if pd.isna(med) else f"{med * 100:.2f} %")
        c[3].metric("dq_suspect BAs (excluded)", f"{int(r['N_DQ_SUSPECT_BAS'] or 0)}")
        c[4].metric(
            "Alerts, last 24 h",
            f"{int(r['ALERTS_LAST_24H'] or 0)}",
            help=f"Hours at {queries.ALERT_RATIO}x their p90 error norm or more. "
            f"{int(r['ELEVATED_LAST_24H'] or 0)} more were elevated (above the norm, below that).",
        )
        st.caption(
            f"Data {fmt_ts(r['FIRST_HOUR_UTC'])} to {fmt_ts(r['LAST_HOUR_UTC'])}. "
            f"Last stream batch {fmt_ts(r['LAST_BATCH_UTC'])}"
            + (
                ""
                if pd.isna(r["LAST_LAG_SECONDS"])
                else f", lag {float(r['LAST_LAG_SECONDS']) / 60:.1f} min."
            )
        )
    y = load("overview_by_year")
    if not empty(y):
        st.subheader("Is the day-ahead forecast getting better?")
        st.caption(
            "Median and p90 of the hourly abs % error per local year (outlier hours and "
            "dq_suspect BAs excluded). Lower is better; p90 shows how bad the worst tenth of "
            "hours gets."
        )
        long = y.melt(
            id_vars=["YEAR", "N_BAS"],
            value_vars=["MEDIAN_APE", "P90_APE"],
            var_name="STAT",
            value_name="APE",
        )
        long["STAT"] = long["STAT"].map({"MEDIAN_APE": "median", "P90_APE": "p90"})
        long["APE %"] = long["APE"] * 100
        chart = (
            alt.Chart(long)
            .mark_line(point=True)
            .encode(
                x=alt.X("YEAR:O", title="Year (local)"),
                y=alt.Y("APE %:Q", title="Abs % error"),
                color=alt.Color("STAT:N", title=""),
                tooltip=["YEAR", "STAT", alt.Tooltip("APE %:Q", format=".2f"), "N_BAS"],
            )
            .properties(height=280)
        )
        show_chart(chart)
        sql_expander("overview_kpis", "overview_by_year")
    st.caption(f"Data access: {dbmod.get_db().mode}. {ATTRIBUTION}")


def regime_finding(d: pd.DataFrame) -> None:
    """One sentence under the regime chart: lowest-error regime vs the coldest and hottest.

    The SQL returns one row per season x regime; per regime the seasonal medians are averaged,
    weighted by hours (an approximation of the all-season median, and the text says so).
    """
    d = d.dropna(subset=["MEDIAN_APE %", "N_HOURS", "REGIME_KEY"])
    d = d[pd.to_numeric(d["N_HOURS"], errors="coerce") > 0]
    if d.empty:
        return
    w = d.assign(_W=d["MEDIAN_APE %"] * d["N_HOURS"])
    g = w.groupby("REGIME_KEY").agg(W=("_W", "sum"), N=("N_HOURS", "sum"), R=("REGIME", "first"))
    if len(g) < 2:
        return
    g["MED"] = g["W"] / g["N"]
    low, high = g["MED"].idxmin(), g["MED"].idxmax()
    cold, hot = g.index.min(), g.index.max()

    def part(key) -> str:
        return f"**{g.loc[key, 'R']}** ({pct_text(g.loc[key, 'MED'])})"

    extremes = "; ".join(
        f"{name} {part(key)}"
        for name, key in (("coldest", cold), ("hottest", hot))
        if key not in (low, high)
    )
    st.write(
        f"Lowest error at {part(low)}, highest at {part(high)}"
        + (f"; {extremes}" if extremes else "")
        + " (per regime: seasonal medians averaged by hours)."
    )


def page_q1() -> None:
    st.title("Q1 Where & when do forecasts miss?")
    st.caption(
        "Abs % error = |day-ahead forecast - demand| / demand, per hour. Outlier hours (> 50 %) "
        "and dq_suspect BAs (persistent bias > 10 %) are excluded. The date range applies to "
        "every tab."
    )
    start, end = date_range("q1", queries.FULL_START, queries.FULL_END)
    tabs = st.tabs(["BA ranking", "Season x hour", "Temperature", "Trend", "New York zones"])

    with tabs[0]:
        c1, c2, c3 = st.columns(3)
        with c1:
            season = season_pick("q1_season")
        with c2:
            regime = regime_pick("q1_regime")
        with c3:
            hour = st.selectbox("Local hour", ["all", *range(24)], key="q1_hour")
        hour = None if hour == "all" else int(hour)
        min_hours = 500 if hour is None and regime is None else 50
        df = load(
            "q1_ba_ranking",
            start_date=start,
            end_date=end,
            season=season,
            local_hour=hour,
            regime_key=regime,
            min_hours=min_hours,
        )
        if not empty(df):
            d = as_pct(df, ["MEDIAN_APE", "P90_APE", "MAPE", "BIAS_PCT"])
            base = alt.Chart(d).encode(y=alt.Y("BA_CODE:N", sort="-x", title=None))
            bars = base.mark_bar().encode(
                x=alt.X("MEDIAN_APE %:Q", title="Abs % error: median (bar), p90 (tick)"),
                color=alt.Color(
                    "QUARTILE:O", title="Quartile", scale=alt.Scale(scheme="reds", reverse=True)
                ),
                tooltip=[
                    "BA_CODE",
                    "BA_NAME",
                    "REGION_CODE",
                    "N_HOURS",
                    "MEDIAN_APE %",
                    "P90_APE %",
                    "BIAS_PCT %",
                    "RANK_MEDIAN",
                ],
            )
            ticks = base.mark_tick(color="black", thickness=2).encode(x="P90_APE %:Q")
            show_chart(
                (bars + ticks).properties(
                    height=max(240, 16 * len(d)),
                    title="BAs ranked by median abs % error (worst at the top)",
                )
            )
            ranked = d.dropna(subset=["MEDIAN_APE %"])
            if len(ranked) >= 2:
                worst = ranked.loc[ranked["MEDIAN_APE %"].idxmax()]
                best = ranked.loc[ranked["MEDIAN_APE %"].idxmin()]
                st.write(
                    f"Of {len(ranked)} ranked BAs, **{worst['BA_CODE']}** misses most "
                    f"(median {pct_text(worst['MEDIAN_APE %'])}) and **{best['BA_CODE']}** "
                    f"least (median {pct_text(best['MEDIAN_APE %'])})."
                )
            st.caption(
                f"A BA needs at least {min_hours:,} hours in the filter to be ranked. "
                "QUARTILE 1 = the worst quarter."
            )
            show_table(d)
        sql_expander("q1_ba_ranking")

    with tabs[1]:
        c1, c2 = st.columns(2)
        with c1:
            regime_h = regime_pick("q1h_regime")
        with c2:
            ba = st.selectbox("BA", ["all ranked BAs", *ba_options()], key="q1h_ba")
        df = load(
            "q1_heatmap",
            start_date=start,
            end_date=end,
            regime_key=regime_h,
            ba_code=None if ba == "all ranked BAs" else ba,
        )
        if not empty(df):
            d = as_pct(df, ["MEDIAN_APE", "P90_APE"])
            chart = (
                alt.Chart(d)
                .mark_rect()
                .encode(
                    x=alt.X("LOCAL_HOUR:O", title="Local hour"),
                    y=alt.Y("SEASON:N", sort=SEASON_ORDER, title=None),
                    color=alt.Color(
                        "MEDIAN_APE %:Q",
                        title="Median abs % error",
                        scale=alt.Scale(scheme="orangered"),
                    ),
                    tooltip=[
                        "SEASON",
                        "LOCAL_HOUR",
                        "MEDIAN_APE %",
                        "P90_APE %",
                        "N_HOURS",
                        "N_BAS",
                        "HOUR_RANK_IN_SEASON",
                    ],
                )
                .properties(height=220, title="Median abs % error by season and local hour")
            )
            show_chart(chart)
            cells = d.dropna(subset=["MEDIAN_APE %"])
            if not cells.empty:
                top = cells.loc[cells["MEDIAN_APE %"].idxmax()]
                st.write(
                    f"The worst cell is **{top['SEASON']}, local hour {int(top['LOCAL_HOUR'])}** "
                    f"(median {pct_text(top['MEDIAN_APE %'])}, "
                    f"{int(top['N_HOURS']):,} BA-hours)."
                )
            worst = d[d["HOUR_RANK_IN_SEASON"] == 1][["SEASON", "LOCAL_HOUR", "MEDIAN_APE %"]]
            st.write("Worst local hour per season:")
            show_table(worst)
        sql_expander("q1_heatmap")

    with tabs[2]:
        ba = st.selectbox("BA", ["all ranked BAs", *ba_options()], key="q1r_ba")
        df = load(
            "q1_by_regime",
            start_date=start,
            end_date=end,
            ba_code=None if ba == "all ranked BAs" else ba,
        )
        if not empty(df):
            d = as_pct(df, ["MEDIAN_APE", "P90_APE", "SHARE_OF_HOURS"])
            d["REGIME"] = d["REGIME_LABEL"].map(deg_f)
            chart = (
                alt.Chart(d)
                .mark_line(point=True)
                .encode(
                    x=alt.X(
                        "REGIME:N",
                        sort=[deg_f(label) for _, label, *_ in TEMP_REGIMES],
                        title="Actual temperature (stations)",
                    ),
                    y=alt.Y("MEDIAN_APE %:Q", title="Median abs % error"),
                    color=alt.Color("SEASON:N", sort=SEASON_ORDER, title="Season"),
                    tooltip=["SEASON", "REGIME", "MEDIAN_APE %", "P90_APE %", "N_HOURS"],
                )
                .properties(height=300, title="Median abs % error by temperature regime")
            )
            show_chart(chart)
            regime_finding(d)
            show_table(d.drop(columns=["REGIME"]))
        sql_expander("q1_by_regime")

    with tabs[3]:
        ba = st.selectbox("BA", ba_options(), key="q1t_ba")
        df = load("q1_rolling", ba_code=ba, start_date=start, end_date=end)
        if not empty(df):
            d = df[df["ROLLING_30D_MAPE"].notna()].copy()
            d["DATE"] = pd.to_datetime(d["DATE"])
            long = d.melt(
                id_vars=["DATE"],
                value_vars=["ROLLING_30D_MAPE", "ROLLING_12M_MAPE"],
                var_name="WINDOW",
                value_name="MAPE",
            )
            long["WINDOW"] = long["WINDOW"].map(
                {"ROLLING_30D_MAPE": "30-day", "ROLLING_12M_MAPE": "12-month"}
            )
            long["MAPE %"] = long["MAPE"] * 100
            chart = (
                alt.Chart(long)
                .mark_line()
                .encode(
                    x=alt.X("DATE:T", title=None),
                    y=alt.Y("MAPE %:Q", title="Rolling mean abs % error (MAPE)"),
                    color=alt.Color("WINDOW:N", title="Window"),
                    tooltip=[
                        alt.Tooltip("DATE:T"),
                        "WINDOW",
                        alt.Tooltip("MAPE %:Q", format=".2f"),
                    ],
                )
                .properties(height=300, title=f"{ba}: rolling mean abs % error")
            )
            show_chart(chart)
        sql_expander("q1_rolling")

    with tabs[4]:
        st.write(
            "NYISO zones (NYISO pal actuals vs isolf day-ahead forecast) against the NYISO system "
            "as EIA-930 reports it (BA NYIS), over the same hours. A cross-source join on the "
            "UTC hour."
        )
        df = load("q1_ny_zones", start_date=start, end_date=end)
        if not empty(df, "No NYISO zone hours in this range."):
            d = as_pct(
                df,
                [
                    "MAPE",
                    "MEDIAN_APE",
                    "P90_APE",
                    "BIAS_PCT",
                    "SYSTEM_MAPE_EIA",
                    "SYSTEM_MAPE_ZONESUM",
                ],
            )
            sys_mape = float(d["SYSTEM_MAPE_EIA %"].mean())
            bars = (
                alt.Chart(d)
                .mark_bar()
                .encode(
                    y=alt.Y("ZONE_NAME:N", sort="-x", title=None),
                    x=alt.X("MAPE %:Q", title="Mean abs % error (red line = NYISO system, EIA)"),
                    tooltip=[
                        "ZONE_NAME",
                        "MAPE %",
                        "P90_APE %",
                        "BIAS_PCT %",
                        "RATIO_TO_SYSTEM",
                        "N_HOURS",
                    ],
                )
            )
            rule = alt.Chart(pd.DataFrame({"x": [sys_mape]})).mark_rule(color="red").encode(x="x:Q")
            show_chart((bars + rule).properties(height=300, title="NYISO zones: mean abs % error"))
            worst = d.iloc[0]
            st.write(
                f"Worst zone **{worst['ZONE_NAME']}** misses "
                f"**{float(worst['RATIO_TO_SYSTEM']):.1f}x** the system error "
                f"({float(worst['MAPE %']):.2f} % vs {sys_mape:.2f} %)."
            )
            show_table(d)
        sql_expander("q1_ny_zones")


def page_q2() -> None:
    st.title("Q2 Why: does the weather forecast's own error explain the miss?")
    st.caption(
        "Temperature error = day-1 forecast minus ERA5 actual, in °F (population-weighted over "
        "the BA's weather points). Every number on this page covers only the hours that have "
        "both weather series; hours in the date range without them drop out."
    )
    start, end = date_range("q2", queries.WEATHER_START, queries.FULL_END)
    season = season_pick("q2_season")
    c1, c2 = st.columns([3, 2])
    with c1:
        st.subheader("Load miss by size of the temperature miss")
        df = load("q2_temp_bins", start_date=start, end_date=end, ba_code=None, season=season)
        if not empty(df):
            d = as_pct(df, ["MEAN_APE", "MEDIAN_APE", "P90_APE", "SHARE_OF_HOURS"])
            d["BIN"] = d["BIN_LABEL"].map(deg_f)
            chart = (
                alt.Chart(d)
                .mark_bar()
                .encode(
                    x=alt.X("BIN:N", sort=list(d["BIN"]), title="|Temperature forecast error|"),
                    y=alt.Y("MEAN_APE %:Q", title="Mean abs % error of the load forecast"),
                    tooltip=[
                        "BIN",
                        "N_HOURS",
                        "MEAN_APE %",
                        "MEDIAN_APE %",
                        "P90_APE %",
                        alt.Tooltip("LIFT_VS_FIRST_BIN:Q", format=".2f"),
                    ],
                )
                .properties(height=280)
            )
            show_chart(chart)
            first, last = d.iloc[0], d.iloc[-1]
            lift = pd.to_numeric(last["LIFT_VS_FIRST_BIN"], errors="coerce")
            if len(d) >= 2 and pd.notna(lift):
                st.write(
                    f"Hours with a temperature miss of {last['BIN']} have "
                    f"**{float(lift):.1f}x** the load error of hours with a "
                    f"{first['BIN']} miss ({int(last['N_HOURS']):,} hours)."
                )
        sql_expander("q2_temp_bins")
    with c2:
        st.subheader("Miss hours vs temperature error")
        big = st.slider("'Big' temperature miss (°F)", 2.0, 10.0, 4.0, 0.5, key="q2_big")
        mh = load(
            "q2_miss_hours",
            start_date=start,
            end_date=end,
            big_temp_err_f=float(big),
            min_hours=500,
        )
        if not empty(mh):
            d = as_pct(mh, ["MISS_RATE", "SHARE_BIG_TEMP_ERR_MISS", "SHARE_BIG_TEMP_ERR_NORMAL"], 1)
            show_table(
                d[
                    [
                        "BA_CODE",
                        "N_MISS",
                        "TEMP_ERR_LIFT",
                        "SHARE_BIG_TEMP_ERR_MISS %",
                        "SHARE_BIG_TEMP_ERR_NORMAL %",
                    ]
                ]
            )
            st.caption(
                "A miss hour is above the BA's p90 error norm. TEMP_ERR_LIFT > 1: miss hours had "
                "larger weather-forecast errors than normal hours."
            )
        sql_expander("q2_miss_hours")

    st.subheader("Per BA: share of the miss explained by the temperature miss")
    reg = load("q2_ba_regression", start_date=start, end_date=end, season=season, min_hours=500)
    if not empty(reg):
        st.caption(
            "One dot per BA. Further right: more of the load miss moves with the temperature "
            "miss. Above zero: a too-warm forecast goes with an over-forecast of load (expected "
            "in summer; in winter the sign flips)."
        )
        d = reg.copy()
        d["SLOPE_SIGNED_PP_PER_F"] = d["SLOPE_SIGNED_PER_F"] * 100
        chart = (
            alt.Chart(d)
            .mark_circle(size=90)
            .encode(
                x=alt.X("R2_ABS:Q", title="R²: |load miss| on |temperature miss|"),
                y=alt.Y("SLOPE_SIGNED_PP_PER_F:Q", title="Signed slope, pp of load per °F"),
                tooltip=[
                    "BA_CODE",
                    "BA_NAME",
                    "N_HOURS",
                    alt.Tooltip("R2_ABS:Q", format=".3f"),
                    alt.Tooltip("R2_SIGNED:Q", format=".3f"),
                    alt.Tooltip("SLOPE_SIGNED_PP_PER_F:Q", format=".3f"),
                ],
            )
        )
        labels = (
            alt.Chart(d)
            .mark_text(dx=12, align="left")
            .encode(x="R2_ABS:Q", y="SLOPE_SIGNED_PP_PER_F:Q", text="BA_CODE:N")
        )
        show_chart((chart + labels).properties(height=320))
        show_table(as_pct(reg, ["MAPE"]))
    sql_expander("q2_ba_regression")


def page_q3() -> None:
    st.title("Q3 Cost: what does a miss cost in New York?")
    st.caption(
        "Price gap = real-time LBMP (hourly mean of 5-min) minus day-ahead LBMP, $/MWh, per "
        "NYISO zone. Cost proxy per hour = |error MW| x |gap| (an indicator, not a settlement). "
        "A miss hour is one whose abs % error is above that zone's p90 over the selected dates."
    )
    start, end = date_range("q3", queries.FULL_START, queries.FULL_END)
    df = load("q3_zone_cost", start_date=start, end_date=end)
    if not empty(df, "No NYISO zone hours with prices in this range."):
        long = df.melt(
            id_vars=["ZONE_NAME"],
            value_vars=["AVG_ABS_GAP_MISS", "AVG_ABS_GAP_NORMAL"],
            var_name="HOURS",
            value_name="GAP",
        )
        long["HOURS"] = long["HOURS"].map(
            {"AVG_ABS_GAP_MISS": "miss hours", "AVG_ABS_GAP_NORMAL": "normal hours"}
        )
        c1, c2 = st.columns(2)
        with c1:
            chart = (  # dot plot: works in Altair 4 (SiS) and 5
                alt.Chart(long)
                .mark_circle(size=110)
                .encode(
                    y=alt.Y("ZONE_NAME:N", title=None),
                    x=alt.X("GAP:Q", title="Mean |RT - DA| $/MWh"),
                    color=alt.Color("HOURS:N", title=""),
                    tooltip=["ZONE_NAME", "HOURS", alt.Tooltip("GAP:Q", format=".2f")],
                )
                .properties(height=360, title="Real-time vs day-ahead price gap")
            )
            show_chart(chart)
        with c2:
            chart = (
                alt.Chart(df)
                .mark_bar()
                .encode(
                    y=alt.Y("ZONE_NAME:N", sort="-x", title=None),
                    x=alt.X("COST_PER_MISS_HOUR:Q", title="$ per miss hour (|MW| x |gap|)"),
                    tooltip=[
                        "ZONE_NAME",
                        alt.Tooltip("COST_PER_MISS_HOUR:Q", format=",.0f"),
                        alt.Tooltip("COST_PER_NORMAL_HOUR:Q", format=",.0f"),
                        "N_MISS_HOURS",
                    ],
                )
                .properties(height=360, title="Cost proxy per miss hour")
            )
            show_chart(chart)
        tot_m, tot_n = df["COST_USD_MISS"].sum(), df["COST_USD_NORMAL"].sum()
        n_m, n_n = df["N_MISS_HOURS"].sum(), df["N_NORMAL_HOURS"].sum()
        if n_m and n_n:
            st.write(
                f"Miss hours are {n_m / (n_m + n_n):.0%} of zone-hours but carry "
                f"**{tot_m / (tot_m + tot_n):.0%}** of the cost proxy "
                f"(${tot_m:,.0f} of ${tot_m + tot_n:,.0f})."
            )
        show_table(as_pct(df, ["MISS_THRESHOLD_APE"]))
    sql_expander("q3_zone_cost")
    with st.expander("Nodal detail (generator price nodes, optional)"):
        nodes = load("q3_node_cost", start_date=start, end_date=end, limit_nodes=25)
        if not empty(nodes, "No node prices loaded (Q3 nodal is optional)."):
            show_table(nodes)
        st.code(queries.sql_text("q3_node_cost"), language="sql")


def _live_body(hours: int, entity_type: str | None) -> None:
    live = load("q4_live", hours=hours, entity_type=entity_type)
    alerts = load("q4_alerts", hours=hours)
    if empty(live, "No live rows yet."):
        return
    last = live["LAST_ACTUAL_UTC"].iloc[0]
    now = pd.Timestamp.now(tz="UTC").tz_localize(None)
    age_h = (now - pd.Timestamp(last)).total_seconds() / 3600 if pd.notna(last) else None
    sev = live["SEVERITY"]
    c = st.columns(5)
    c[0].metric(  # short value: a full timestamp is cut off in a fifth of the page width
        "Newest actual (UTC)",
        "n/a" if pd.isna(last) else pd.Timestamp(last).strftime("%b %d %H:%M"),
        help=fmt_ts(last),
    )
    c[1].metric("Data age", "n/a" if age_h is None else f"{age_h:.1f} h")
    c[2].metric(
        "Alerts", f"{int((sev == 'alert').sum())}",
        help=f"Hours at {queries.ALERT_RATIO}x their p90 error norm or more",
    )  # fmt: skip
    c[3].metric(
        "Elevated", f"{int((sev == 'elevated').sum())}",
        help="Hours above their p90 error norm, below the alert level",
    )  # fmt: skip
    c[4].metric("Entities alerting", f"{live.loc[sev == 'alert', 'ENTITY'].nunique()}")
    if age_h is not None and age_h > 6:
        st.info("The stream is not running right now; this is the last live window recorded.")

    st.subheader("Alerts")
    with_elevated = st.checkbox("Include elevated hours", value=False, key="q4_elevated")
    if alerts is not None and not alerts.empty:
        a = alerts if with_elevated else alerts[alerts["SEVERITY"] == "alert"]
        a = a.assign(_TIER=(a["SEVERITY"] != "alert").astype(int))
        a = a.sort_values(["_TIER", "HOUR_START_UTC", "RATIO"], ascending=[True, False, False])
        cols = ["SEVERITY"] + [x for x in a.columns if x not in ("SEVERITY", "_TIER")]
        if a.empty:
            st.write("No alerts in the window (only elevated hours).")
        else:
            # live hours carry no temperature (no live weather feed): hide the empty
            # TEMP_ACTUAL_F / REGIME_KEY columns instead of a column of None
            show_table(as_pct(drop_empty_columns(a[cols]), ["ABS_PCT_ERROR", "NORM_P90"]))
    else:
        st.write("No alerts in the window.")

    st.subheader("Actual vs day-ahead forecast (red = alert, orange = elevated)")
    st.caption("One panel per entity, MW on its own scale; times in UTC.")
    d = live.copy()
    d["HOUR_START_UTC"] = pd.to_datetime(d["HOUR_START_UTC"])
    long = d.melt(
        id_vars=["ENTITY", "HOUR_START_UTC", "SEVERITY", "RATIO"],
        value_vars=["ACTUAL_MW", "FORECAST_MW"],
        var_name="SERIES",
        value_name="MW",
    ).dropna(subset=["MW"])
    long["SERIES"] = long["SERIES"].map(
        {"ACTUAL_MW": "actual", "FORECAST_MW": "day-ahead forecast"}
    )
    long["PT"] = long["SEVERITY"].where(long["SERIES"] == "actual")
    base = alt.Chart(long).encode(
        x=alt.X("HOUR_START_UTC:T", title=None, axis=alt.Axis(format="%d %Hh", labelAngle=0)),
        y=alt.Y("MW:Q", title=None, scale=alt.Scale(zero=False)),
    )
    lines = base.mark_line(strokeWidth=1.5).encode(
        color=alt.Color("SERIES:N", title="", scale=alt.Scale(range=["#1f77b4", "#aaaaaa"]))
    )
    tip = ["ENTITY", "HOUR_START_UTC", "MW", "RATIO", "SEVERITY"]
    elevated = (
        base.transform_filter(alt.datum.PT == "elevated")
        .mark_point(color="#ff9f1c", filled=True, size=25)
        .encode(tooltip=tip)
    )
    alerted = (
        base.transform_filter(alt.datum.PT == "alert")
        .mark_point(color="#d62728", filled=True, size=45)
        .encode(tooltip=tip)
    )
    grid = (
        alt.layer(lines, elevated, alerted, data=long)
        .properties(width=220, height=90)
        .facet(facet=alt.Facet("ENTITY:N", title=None), columns=4)
        .resolve_scale(y="independent")
    )
    st.altair_chart(grid)
    with st.expander("All rows in the window"):
        show_table(as_pct(live, ["ABS_PCT_ERROR", "NORM_P90"]))
    sql_expander("q4_live", "q4_alerts")


def page_q4() -> None:
    st.title("Q4 Live panel")
    st.caption(
        "Real-time load vs the day-ahead forecast. An hour is **elevated** when its abs % error "
        "exceeds that BA's or zone's p90 norm for the same month and local hour, and an "
        f"**alert** at {queries.ALERT_RATIO}x the norm or more. Live hours carry no temperature "
        "yet (there is no live weather feed), so their norm covers all weather. "
        "Refreshes every 5 minutes while open (the stream lands new data every ~5 minutes)."
    )
    c1, c2 = st.columns(2)
    hours = c1.selectbox("Window (hours)", [24, 48, 72, 168], index=1, key="q4_hours")
    et = c2.radio("Entities", ["all", "ba", "nyiso_zone"], horizontal=True, key="q4_type")
    entity_type = None if et == "all" else et
    if st.button("Refresh now", key="q4_refresh"):
        _cached_live.clear()
    fragment = getattr(st, "fragment", None)
    if fragment is not None:
        fragment(run_every=300)(_live_body)(int(hours), entity_type)
    else:  # old Streamlit: manual refresh only
        _live_body(int(hours), entity_type)


_STAGE_METRIC = {
    1: "newest source interval",
    2: "last micro-batch",
    3: "last warehouse load",
    4: "newest hour served",
}


def age_text(ts) -> str:
    """How long ago a UTC timestamp was, in words a viewer reads at a glance."""
    if ts is None or pd.isna(ts):
        return "n/a"
    now = pd.Timestamp.now(tz="UTC").tz_localize(None)
    mins = (now - pd.Timestamp(ts)).total_seconds() / 60
    if mins < 1:
        return "just now"
    if mins < 90:
        return f"{mins:.0f} min ago"
    if mins < 48 * 60:
        return f"{mins / 60:.1f} h ago"
    return f"{mins / 1440:.1f} days ago"


def page_pipeline() -> None:
    st.title("Pipeline status: is data flowing end to end?")
    st.caption(
        "Each stage of the pipeline leaves a timestamp in the warehouse. Four recent times, in "
        "this order, mean new data is moving from the sources to this app right now."
    )
    st.markdown(
        "**Cloud Run pollers → Cloud Storage + Pub/Sub → Databricks → Snowflake → "
        "Streamlit / Claude**"
    )
    if st.button("Refresh now", key="pipe_refresh"):
        _cached_live.clear()
    df = load("pipeline_status")
    if empty(df, "No pipeline activity recorded yet."):
        return
    df = df.sort_values("STAGE_KEY")
    now = pd.Timestamp.now(tz="UTC").tz_localize(None)
    ages = {
        int(r["STAGE_KEY"]): (now - pd.Timestamp(r["LAST_UTC"])).total_seconds() / 60
        for _, r in df.iterrows()
        if pd.notna(r["LAST_UTC"])
    }
    moving = [ages.get(k) for k in (1, 2, 3)]
    if all(a is not None and a < 90 for a in moving):
        st.success(
            f"Live: every stage moved in the last {max(moving):.0f} minutes, from the source "
            "data to the warehouse."
        )
    else:
        st.info("The stream is not running right now; these are the last recorded times.")
    cols = st.columns(len(df))
    for i, (_, r) in enumerate(df.iterrows()):  # no zip(strict=): SiS may run Python < 3.10
        k = int(r["STAGE_KEY"])
        with cols[i]:
            st.markdown(f"**{k}. {r['STAGE']}**")
            st.caption(str(r["TOOL"]))
            st.metric(_STAGE_METRIC.get(k, "last activity"), age_text(r["LAST_UTC"]))
            detail = f"{fmt_ts(r['LAST_UTC'])}"
            if pd.notna(r["ACTIVITY"]):
                detail += f" · {int(r['ACTIVITY']):,} {r['ACTIVITY_LABEL']}"
            if pd.notna(r["LAG_SECONDS"]):
                detail += f" · lag {float(r['LAG_SECONDS']) / 60:.0f} min behind the source"
            st.caption(detail)
    b = load("check_stream_batches", hours=48)
    if b is not None and not b.empty:
        st.subheader("The stream over its last 48 hours")
        st.caption("Each bar is one hour of micro-batches; gaps would show the stream stopping.")
        d = b.copy()
        d["HOUR_UTC"] = pd.to_datetime(d["HOUR_UTC"])
        d["AVG_LAG_MIN"] = pd.to_numeric(d["AVG_LAG_SECONDS"], errors="coerce") / 60
        c1, c2 = st.columns(2)
        with c1:
            show_chart(
                alt.Chart(d)
                .mark_bar()
                .encode(
                    x=alt.X("HOUR_UTC:T", title="Hour (UTC)"),
                    y=alt.Y("N_BATCHES:Q", title="Micro-batches", stack=True),
                    color=alt.Color("STREAM:N", title="Feed"),
                    tooltip=["STREAM", "HOUR_UTC", "N_BATCHES", "ROWS_IN"],
                )
                .properties(height=260, title="Micro-batches per hour")
            )
        with c2:
            # day-ahead / look-ahead feeds post future intervals (negative lag): measured feeds only
            measured = d[d["AVG_LAG_MIN"] >= 0]
            show_chart(
                alt.Chart(measured)
                .mark_line(point=True)
                .encode(
                    x=alt.X("HOUR_UTC:T", title="Hour (UTC)"),
                    y=alt.Y("AVG_LAG_MIN:Q", title="Minutes"),
                    color=alt.Color("STREAM:N", title="Feed"),
                    tooltip=["STREAM", "HOUR_UTC", alt.Tooltip("AVG_LAG_MIN:Q", format=".1f")],
                )
                .properties(height=260, title="Average lag behind the source")
            )
    sql_expander("pipeline_status", "check_stream_batches")


def page_checks() -> None:
    st.title("Data checks: proving the numbers")
    st.write(
        "Each check recomputes something from the warehouse that has an expected value. "
        "PASSED = TRUE is the expectation; the SQL is shown under each table."
    )

    def check(name: str, title: str, note: str, **params) -> None:
        st.subheader(title)
        st.caption(note)
        df = load(name, **params)
        if df is not None:
            if "PASSED" in df.columns and len(df):
                judged = df["PASSED"].dropna()
                ok = int(judged.astype(bool).sum())
                (st.success if ok == len(judged) else st.warning)(f"{ok} of {len(judged)} passed")
            show_table(df)
        with st.expander("SQL"):
            st.code(queries.sql_text(name), language="sql")

    check(
        "check_key_uniqueness",
        "Keys and SCD2 joins",
        "VALUE must equal EXPECTED (0): no duplicate keys, one current version per BA.",
    )
    check(
        "check_rows_per_year",
        "Rows per year vs the most possible",
        "Coverage = rows / (entities x hours in the year's span); duplicates must be 0.",
    )
    check(
        "check_null_shares",
        "Missing values and excluded hours",
        "Share of blank demand/forecast cells and of outlier hours (abs % error > 50 %), "
        "recomputed from the warehouse.",
    )
    check(
        "check_eia_vs_nyiso_day",
        "EIA NYIS vs NYISO zones, per day",
        "Two publishers, one quantity: daily MWh must agree within 2 %.",
        start_date=None,
        end_date=None,
    )
    check(
        "check_region_day_sum",
        "Demand per region and UTC day",
        "Each BA has 24 rows per UTC day; demand within 25 % of the same weekday a week earlier.",
        check_date=None,
    )
    check(
        "check_temp_sources",
        "Station vs ERA5 temperature, per BA",
        "NOAA ISD (station, drives regimes) minus ERA5 (grid, Q2's actual). Q2 measures the "
        "forecast error against ERA5 so this offset does not count as a forecast miss.",
    )
    st.subheader("One hour by hand")
    ba = st.selectbox("BA", ba_options(), key="chk_ba")
    ex = load("check_example_hour", ba_code=ba, hour_start_utc=None)
    if not empty(ex):
        st.caption("Latest complete hour; stored values next to the recomputed ones.")
        show_table(ex.T.reset_index().rename(columns={"index": "COLUMN", 0: "VALUE"}).astype(str))
    with st.expander("SQL"):
        st.code(queries.sql_text("check_example_hour"), language="sql")
    check(
        "check_reconciliation",
        "Source vs warehouse (stage 3 reconciliation)",
        "Latest run per check: Gold export manifest vs Snowflake after MERGE.",
    )
    check(
        "check_stream_batches", "Stream micro-batches", "Batches, rows and lag per hour.", hours=48
    )


def page_about() -> None:
    st.title("About GridWatch")
    st.write(
        'ADSP 31011 Cloud-Native Data Engineering, final project (Team 5 "Jet2 Holiday"). '
        "Cloud Run pollers -> Cloud Storage + Pub/Sub -> Databricks (Bronze/Silver/Gold Delta) "
        "-> Snowflake star schema (GRIDWATCH.DW) -> this app and Claude over an MCP server."
    )
    st.subheader("Pipeline")
    show_table(pd.DataFrame(PIPELINE, columns=["STAGE", "TOOL", "JOB"]))
    st.subheader("Team")
    show_table(pd.DataFrame(TEAM, columns=["MEMBER", "STAGE OWNED"]))
    st.subheader("How the numbers are proved")
    st.markdown(
        "- **Reconciliation:** `tools/reconcile.py` compares the row counts and totals in each "
        "Gold export manifest with Snowflake after the MERGE; results are in "
        "`OPS.RECONCILIATION` and `docs/evidence/reconciliation/`.\n"
        "- **Cross-engine numbers check:** `tools/check_numbers.py` runs this app's SQL on "
        "Snowflake and independent Spark SQL on the Databricks Gold tables and compares the "
        "Q1-Q4 results; output in `docs/evidence/numbers/`.\n"
        "- **Key checks:** the Data checks page recomputes key uniqueness, SCD2 joins, coverage, "
        "null shares and cross-source agreement live from the warehouse, each with its SQL."
    )
    st.subheader("Sources and attribution")
    st.markdown(
        "- **Source: U.S. Energy Information Administration**, Hourly Electric Grid Monitor "
        "(EIA-930), bulk files and API v2. Public domain.\n"
        "- **NYISO** public market data (load, load forecast, LBMP), used academically with "
        "attribution; raw files are not redistributed.\n"
        "- **Open-Meteo** ERA5 actuals and archived forecasts, **CC BY 4.0**; NOAA ISD-Lite "
        "station temperatures (public domain).\n"
        "- **U.S. Census Bureau** city population estimates, for the BA weather weights."
    )
    st.subheader("Definitions")
    show_table(pd.DataFrame(sorted(METRICS.items()), columns=["TERM", "DEFINITION"]))
    st.subheader("Data dictionary (GRIDWATCH.DW)")
    st.caption("Columns the app reads; load-metadata columns are left out.")
    for table, cols in TABLES.items():
        with st.expander(table):
            if table in GRAIN:
                st.write(f"Grain: {GRAIN[table]}.")
            show_table(
                pd.DataFrame([(c, column_note(c)) for c in cols], columns=["COLUMN", "DESCRIPTION"])
            )
    st.subheader("Queries")
    show_table(
        pd.DataFrame(
            [(q.name, f"app/sql/{q.file}", q.title) for q in queries.QUERIES.values()],
            columns=["QUERY", "FILE", "WHAT"],
        )
    )
    st.caption(f"Data access: {dbmod.get_db().mode}.")


RENDER = {
    "Overview": page_overview,
    "Pipeline status": page_pipeline,
    "Q1 Where & when": page_q1,
    "Q2 Why": page_q2,
    "Q3 Cost": page_q3,
    "Q4 Live panel": page_q4,
    "Data checks": page_checks,
    "About": page_about,
}


def main() -> None:
    st.sidebar.title("GridWatch")
    page = st.sidebar.radio("Page", PAGES, key="page")
    if dbmod.demo_enabled():
        st.sidebar.warning("Demo mode: synthetic data, not real measurements.")
    st.sidebar.caption(ATTRIBUTION)
    RENDER[page]()


main()
