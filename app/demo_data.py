"""Synthetic GRIDWATCH.DW data for tests and the app's demo mode (GRIDWATCH_DEMO=1).

What it is: ~400 days of hourly data for 8 balancing authorities (one of them dq_suspect, one
with an SCD2 name change), 60 days of the 11 NYISO zones with DA/RT prices, 12 price nodes,
live alerts, stream batches and reconciliation rows. Tables have exactly the contract columns
(dw_schema.TABLES). Numbers are made up but shaped like the real ones (Week 8: system MAPE
~2-4 %, zones up to ~3x the system, a BA with -29 % bias), so the UI can be checked before
Snowflake has data.

What it is not: a second source of truth. DemoDB.query(name) re-implements each app/sql file in
pandas with the SAME output columns (tests/test_app.py checks the column lists against the SQL),
so the pages render; the numbers themselves are only checked in Snowflake.
"""

from __future__ import annotations

import datetime as dt
import sqlite3
import zlib
from functools import cached_property
from typing import Any

import numpy as np
import pandas as pd
import queries
from dw_schema import TABLES, TEMP_REGIMES

ANCHOR = pd.Timestamp("2026-11-25 04:00")  # newest UTC hour start with an actual
N_DAYS = 400
ZONE_DAYS = 60
LIVE_HOURS = 48
SEED = 31011

# code, name, region, tz, base MW, bias, noise, temp mean F, temp amplitude F, dq_suspect
BAS = [
    (
        "NYIS",
        "New York Independent System Operator",
        "NY",
        "America/New_York",
        17000,
        -0.01,
        0.022,
        55,
        22,
        False,
    ),
    ("ISNE", "ISO New England", "NE", "America/New_York", 14000, 0.0, 0.018, 50, 24, False),
    ("PJM", "PJM Interconnection", "MIDA", "America/New_York", 90000, 0.005, 0.015, 55, 22, False),
    (
        "MISO",
        "Midcontinent Independent System Operator",
        "MIDW",
        "America/Chicago",
        75000,
        0.0,
        0.02,
        52,
        26,
        False,
    ),
    (
        "ERCO",
        "Electric Reliability Council of Texas",
        "TEX",
        "America/Chicago",
        45000,
        0.0,
        0.02,
        70,
        18,
        False,
    ),
    (
        "CISO",
        "California Independent System Operator",
        "CAL",
        "America/Los_Angeles",
        26000,
        0.0,
        0.03,
        62,
        12,
        False,
    ),
    (
        "BPAT",
        "Bonneville Power Administration",
        "NW",
        "America/Los_Angeles",
        7000,
        0.0,
        0.045,
        52,
        15,
        False,
    ),
    ("PSEI", "Puget Sound Energy", "NW", "America/Los_Angeles", 3000, -0.29, 0.03, 50, 12, True),
]
SCD2_BA = "MISO"
SCD2_CHANGE = pd.Timestamp("2026-06-01")
SCD2_OLD_NAME = "Midcontinent Independent Transmission System Operator"

# zone, ptid, load share, extra forecast noise
ZONES = [
    ("WEST", 61752, 0.10, 0.030),
    ("GENESE", 61753, 0.06, 0.035),
    ("CENTRL", 61754, 0.10, 0.045),
    ("NORTH", 61755, 0.03, 0.040),
    ("MHK VL", 61756, 0.05, 0.070),
    ("CAPITL", 61757, 0.08, 0.045),
    ("HUD VL", 61758, 0.07, 0.045),
    ("MILLWD", 61759, 0.02, 0.040),
    ("DUNWOD", 61760, 0.04, 0.035),
    ("N.Y.C.", 61761, 0.31, 0.020),
    ("LONGIL", 61762, 0.14, 0.030),
]
ISOLF = {
    "CAPITL": "Capitl",
    "CENTRL": "Centrl",
    "DUNWOD": "Dunwod",
    "GENESE": "Genese",
    "HUD VL": "Hud Vl",
    "LONGIL": "Longil",
    "MHK VL": "Mhk Vl",
    "MILLWD": "Millwd",
    "N.Y.C.": "N.Y.C.",
    "NORTH": "North",
    "WEST": "West",
}
SEASON_OF_MONTH = {
    12: "winter",
    1: "winter",
    2: "winter",
    3: "spring",
    4: "spring",
    5: "spring",
    6: "summer",
    7: "summer",
    8: "summer",
    9: "fall",
    10: "fall",
    11: "fall",
}
REGIME_LABEL = {k: label for k, label, _lo, _hi in TEMP_REGIMES}


def regime_of(temp: pd.Series) -> pd.Series:
    bins = [-np.inf] + [hi for _k, _l, _lo, hi in TEMP_REGIMES[:-1]] + [np.inf]
    out = pd.cut(temp, bins=bins, right=False, labels=[k for k, *_ in TEMP_REGIMES])
    return out.astype("float").astype("Int64")


# ---------------------------------------------------------------------------- generation
def _ba_frames(rng: np.random.Generator) -> pd.DataFrame:
    hours = pd.date_range(
        ANCHOR - pd.Timedelta(days=N_DAYS), ANCHOR + pd.Timedelta(hours=24), freq="h"
    )
    frames = []
    for code, name, region, tz, base, bias, noise, t_mean, t_amp, dq in BAS:
        n = len(hours)
        local = hours.tz_localize("UTC").tz_convert(tz)
        lh = local.hour.to_numpy()
        doy = local.day_of_year.to_numpy()
        temp = (
            t_mean
            - t_amp * np.cos(2 * np.pi * (doy - 20) / 365.25)
            + 7 * np.sin(2 * np.pi * (lh - 9) / 24)
            + rng.normal(0, 3, n)
        )
        temp_err = rng.normal(0, 2.2, n) + np.where(rng.random(n) < 0.05, rng.normal(0, 8, n), 0)
        # ERA5 (gridded) = station temperature + a per-BA station-vs-grid offset + noise. A separate
        # generator per BA keeps the main random stream (and every other demo number) unchanged.
        era_rng = np.random.default_rng(zlib.crc32(code.encode()))
        temp_era5 = temp + era_rng.normal(0, 1.5) + era_rng.normal(0, 1.0, n)
        temp_fc = temp_era5 + temp_err  # the GFS forecast misses the grid value by temp_err
        shape = 1 + 0.12 * np.sin(2 * np.pi * (lh - 10) / 24)
        weather = 1 + 0.009 * np.clip(temp - 65, 0, None) + 0.006 * np.clip(50 - temp, 0, None)
        demand = base * shape * weather * (1 + rng.normal(0, 0.01, n))
        sens = 0.006 * np.sign(temp - 58)  # warm forecast -> over-forecast in summer
        fc = demand * (1 + bias + rng.normal(0, noise, n) + sens * temp_err)
        fc = np.where(rng.random(n) < 0.003, fc * 1.8, fc)  # reporting glitches -> outliers
        demand = np.where(rng.random(n) < 0.03, np.nan, demand)
        fc = np.where(rng.random(n) < 0.03, np.nan, fc)
        future = hours > ANCHOR
        demand = np.where(future, np.nan, demand)
        temp = np.where(future, np.nan, temp)
        temp_era5 = np.where(future, np.nan, temp_era5)
        df = pd.DataFrame(
            {
                "BA_CODE": code,
                "BA_NAME": name,
                "REGION_CODE": region,
                "TIME_ZONE": tz,
                "IS_REGION": False,
                "HOUR_START_UTC": hours,
                "DATE": pd.to_datetime(local.date),
                "HOUR_KEY": lh,
                "DEMAND_MW": demand.round(1),
                "FORECAST_MW": np.round(fc, 1),
                "TEMP_ACTUAL_F": np.round(temp, 1),
                "TEMP_FORECAST_F": np.round(temp_fc, 1),
                "TEMP_ERA5_F": np.round(temp_era5, 1),
                "DQ_SUSPECT": dq,
            }
        )
        frames.append(df)
    ba = pd.concat(frames, ignore_index=True)
    ba["HOUR_END_UTC"] = ba["HOUR_START_UTC"] + pd.Timedelta(hours=1)
    ba["ERROR_MW"] = ba["FORECAST_MW"] - ba["DEMAND_MW"]
    ape = ba["ERROR_MW"].abs() / ba["DEMAND_MW"]
    ba["ABS_PCT_ERROR"] = ape.where(ba["DEMAND_MW"] > 0)
    ba["IS_OUTLIER"] = (ba["ABS_PCT_ERROR"] > 0.5).fillna(False)
    ba["TEMP_ERROR_F"] = ba["TEMP_FORECAST_F"] - ba["TEMP_ERA5_F"]
    ba["REGIME_KEY"] = regime_of(ba["TEMP_ACTUAL_F"])
    _add_calendar(ba)
    return ba


def _add_calendar(df: pd.DataFrame) -> None:
    df["YEAR"] = df["DATE"].dt.year
    df["MONTH"] = df["DATE"].dt.month
    df["SEASON"] = df["MONTH"].map(SEASON_OF_MONTH)
    df["DATE_KEY"] = df["DATE"].dt.strftime("%Y%m%d").astype(int)


def _zone_frames(rng: np.random.Generator, ba: pd.DataFrame) -> pd.DataFrame:
    ny = ba[
        (ba["BA_CODE"] == "NYIS") & (ba["HOUR_START_UTC"] > ANCHOR - pd.Timedelta(days=ZONE_DAYS))
    ].copy()
    total_share = sum(s for _z, _p, s, _e in ZONES)
    ny_dem = ny["DEMAND_MW"].interpolate(limit_direction="both").to_numpy()
    ny_dem = np.where(ny["HOUR_START_UTC"] > ANCHOR, np.nan, ny_dem)
    ny_fc = ny["FORECAST_MW"].interpolate(limit_direction="both").to_numpy()
    lh = ny["HOUR_KEY"].to_numpy()
    n = len(ny)
    da = 38 + 14 * np.sin(2 * np.pi * (lh - 11) / 24) + rng.normal(0, 3, n)
    frames = []
    for zone, ptid, share, z_noise in ZONES:
        w = share / total_share
        actual = ny_dem * w * (1 + rng.normal(0, 0.004, n))
        fc = ny_fc * w * (1 + rng.normal(-0.02, z_noise, n))
        err = fc - actual
        rt = da + rng.normal(0, 6, n) - 300 * np.nan_to_num(err / actual)
        rt = np.where(np.isnan(actual), np.nan, rt)
        frames.append(
            pd.DataFrame(
                {
                    "ZONE_NAME": zone,
                    "PTID": ptid,
                    "HOUR_START_UTC": ny["HOUR_START_UTC"].to_numpy(),
                    "DATE": ny["DATE"].to_numpy(),
                    "HOUR_KEY": lh,
                    "REGIME_KEY": ny["REGIME_KEY"].to_numpy(),
                    "ACTUAL_MW": np.round(actual, 1),
                    "N_INTERVALS": np.where(np.isnan(actual), 0, 12),
                    "DA_FORECAST_MW": np.round(fc, 1),
                    "DA_LBMP": np.round(da + rng.normal(0, 1.5, n), 2),
                    "RT_LBMP_AVG": np.round(rt, 2),
                }
            )
        )
    z = pd.concat(frames, ignore_index=True)
    z["HOUR_END_UTC"] = z["HOUR_START_UTC"] + pd.Timedelta(hours=1)
    z["ERROR_MW"] = z["DA_FORECAST_MW"] - z["ACTUAL_MW"]
    z["ABS_PCT_ERROR"] = (z["ERROR_MW"].abs() / z["ACTUAL_MW"]).where(z["ACTUAL_MW"] > 0)
    z["RT_MINUS_DA"] = (z["RT_LBMP_AVG"] - z["DA_LBMP"]).round(2)
    z["N_INTERVALS"] = z["N_INTERVALS"].astype(int)
    _add_calendar(z)
    return z


def _node_frames(rng: np.random.Generator, zone: pd.DataFrame) -> pd.DataFrame:
    frames = []
    picks = [z for z, *_ in ZONES]
    for i in range(12):
        zname = picks[i % len(picks)]
        zz = zone[(zone["ZONE_NAME"] == zname) & zone["RT_LBMP_AVG"].notna()]
        n = len(zz)
        offset = rng.normal(0, 4)
        frames.append(
            pd.DataFrame(
                {
                    "PTID": 323500 + i,
                    "NODE_NAME": f"DEMO_GEN_{i + 1:02d}",
                    "LEVEL": "gen",
                    "HOUR_START_UTC": zz["HOUR_START_UTC"].to_numpy(),
                    "DATE_KEY": zz["DATE_KEY"].to_numpy(),
                    "HOUR_KEY": zz["HOUR_KEY"].to_numpy(),
                    "RT_LBMP_AVG": np.round(
                        zz["RT_LBMP_AVG"].to_numpy() + offset + rng.normal(0, 2, n), 2
                    ),
                    "RT_MCC_AVG": np.round(
                        -0.3 * zz["RT_MINUS_DA"].to_numpy() + rng.normal(-1, 2, n), 2
                    ),
                    "RT_MCL_AVG": np.round(rng.normal(1, 0.5, n), 2),
                    "N_INTERVALS": 12,
                }
            )
        )
    p = pd.concat(frames, ignore_index=True)
    p["HOUR_END_UTC"] = p["HOUR_START_UTC"] + pd.Timedelta(hours=1)
    return p


# ---------------------------------------------------------------------------- shared logic
def _norm_join(target: pd.DataFrame, hist: pd.DataFrame, entity: str) -> pd.Series:
    """Contract norm: p90 per entity x month x local hour x regime, coarse fallback < 20 h."""
    h = hist.dropna(subset=["ABS_PCT_ERROR", "REGIME_KEY"])
    fine_keys = [entity, "MONTH", "HOUR_KEY", "REGIME_KEY"]
    coarse_keys = [entity, "MONTH", "REGIME_KEY"]
    g = h.groupby(fine_keys)["ABS_PCT_ERROR"]
    fine = pd.DataFrame({"N": g.size(), "P90": g.quantile(0.9)})
    coarse = h.groupby(coarse_keys)["ABS_PCT_ERROR"].quantile(0.9).rename("P90C")
    t = target[fine_keys].merge(fine.reset_index(), on=fine_keys, how="left")
    t = t.merge(coarse.reset_index(), on=coarse_keys, how="left")
    norm = t["P90"].where(t["N"] >= 20).fillna(t["P90C"])
    norm.index = target.index
    return norm


def _live_window(ba: pd.DataFrame, zone: pd.DataFrame, hours: int):
    last = max(
        ba.loc[ba["DEMAND_MW"].notna(), "HOUR_START_UTC"].max(),
        zone.loc[zone["ACTUAL_MW"].notna(), "HOUR_START_UTC"].max(),
    )
    return last, last - pd.Timedelta(hours=hours - 1)


def _severity(ratio: pd.Series, alert_ratio: float) -> pd.Series:
    """Q4 tier of a flagged hour, as in app/sql/q4_alerts.sql."""
    return pd.Series(
        ["alert" if r >= alert_ratio else "elevated" for r in ratio],
        index=ratio.index,
        dtype=object,
    )


def _live_rows(ba: pd.DataFrame, zone: pd.DataFrame, hours: int) -> pd.DataFrame:
    last, start = _live_window(ba, zone, hours)
    b = ba.assign(ENTITY_TYPE="ba", ENTITY=ba["BA_CODE"], ENTITY_NAME=ba["BA_NAME"])
    b = b[~b["IS_REGION"]]
    b_hist = b[(b["HOUR_START_UTC"] < start) & ~b["IS_OUTLIER"]]
    b_live = b[b["HOUR_START_UTC"] >= start].copy()
    b_live["NORM_CALC"] = _norm_join(b_live, b_hist, "ENTITY")
    b_live["ACTUAL_MW"] = b_live["DEMAND_MW"]
    z = zone.assign(
        ENTITY_TYPE="nyiso_zone",
        ENTITY=zone["ZONE_NAME"],
        ENTITY_NAME=zone["ZONE_NAME"],
        FORECAST_MW=zone["DA_FORECAST_MW"],
        IS_OUTLIER=(zone["ABS_PCT_ERROR"] > 0.5).fillna(False),
        TEMP_ACTUAL_F=np.nan,
    )
    z_hist = z[(z["HOUR_START_UTC"] < start) & ~z["IS_OUTLIER"]]
    z_live = z[z["HOUR_START_UTC"] >= start].copy()
    z_live["NORM_CALC"] = _norm_join(z_live, z_hist, "ENTITY")
    cols = [
        "ENTITY_TYPE",
        "ENTITY",
        "ENTITY_NAME",
        "HOUR_START_UTC",
        "ACTUAL_MW",
        "FORECAST_MW",
        "ERROR_MW",
        "ABS_PCT_ERROR",
        "IS_OUTLIER",
        "TEMP_ACTUAL_F",
        "REGIME_KEY",
        "NORM_CALC",
    ]
    live = pd.concat([b_live[cols], z_live[cols]], ignore_index=True)
    live["LAST_ACTUAL_UTC"] = last
    return live


def _rank_desc(s: pd.Series) -> pd.Series:
    return s.rank(method="min", ascending=False, na_option="bottom").astype(int)


def _ntile(n_rows: int, buckets: int) -> list[int]:
    return [i * buckets // n_rows + 1 for i in range(n_rows)] if n_rows else []


def _between(df: pd.DataFrame, start: Any, end: Any, col: str = "DATE") -> pd.DataFrame:
    s = pd.Timestamp(start) if start else pd.Timestamp.min
    e = pd.Timestamp(end) if end else pd.Timestamp.max
    return df[(df[col] >= s) & (df[col] <= e)]


def _q(s: pd.Series, q: float) -> float:
    s = s.dropna()
    return float(s.quantile(q)) if len(s) else np.nan


def _regr(y: pd.Series, x: pd.Series) -> tuple[float, float, float]:
    """REGR_SLOPE, REGR_R2, CORR over non-null pairs."""
    m = y.notna() & x.notna()
    y, x = y[m].astype(float), x[m].astype(float)
    if len(y) < 2 or x.var() == 0 or y.var() == 0:
        return np.nan, np.nan, np.nan
    corr = float(np.corrcoef(x, y)[0, 1])
    slope = float(np.cov(x, y, ddof=0)[0, 1] / np.var(x))
    return slope, corr * corr, corr


# ---------------------------------------------------------------------------- the backend
class DemoDB:
    mode = "demo (synthetic data, GRIDWATCH_DEMO=1)"

    def __init__(self, seed: int = SEED):
        rng = np.random.default_rng(seed)
        self.ba = _ba_frames(rng)
        self.zone = _zone_frames(rng, self.ba)
        self.node = _node_frames(rng, self.zone)
        self.alerts = self._make_alerts()

    # -- star tables (contract columns), used by sql() and the contract tests
    @cached_property
    def tables(self) -> dict[str, pd.DataFrame]:
        return build_star(self)

    def _make_alerts(self) -> pd.DataFrame:
        live = _live_rows(self.ba, self.zone, LIVE_HOURS)
        hit = live[(live["ABS_PCT_ERROR"] > live["NORM_CALC"]) & ~live["IS_OUTLIER"]].copy()
        hit["NORM_P90"] = hit["NORM_CALC"]
        hit["RATIO"] = hit["ABS_PCT_ERROR"] / hit["NORM_P90"]
        hit["FIRST_ALERTED_UTC"] = hit["HOUR_START_UTC"] + pd.Timedelta(minutes=35)
        hit["UPDATED_UTC"] = hit["HOUR_START_UTC"] + pd.Timedelta(minutes=95)
        cols = [
            "ENTITY_TYPE",
            "ENTITY",
            "HOUR_START_UTC",
            "ABS_PCT_ERROR",
            "NORM_P90",
            "RATIO",
            "TEMP_ACTUAL_F",
            "REGIME_KEY",
            "FIRST_ALERTED_UTC",
            "UPDATED_UTC",
        ]
        return hit[cols].reset_index(drop=True)

    def query(self, name: str, **params: Any) -> pd.DataFrame:
        p = queries.params_for(name, params)
        out = getattr(self, "_" + name)(p)
        return out.reset_index(drop=True)

    def sql(self, text: str) -> pd.DataFrame:
        """Best effort: transpile Snowflake SQL to SQLite and run it on the star tables."""
        import sqlglot
        from sqlglot import exp

        tree = sqlglot.parse_one(text, read="snowflake")
        for t in tree.find_all(exp.Table):
            if t.args.get("db") is not None:
                t.set("db", None)
            if t.args.get("catalog") is not None:
                t.set("catalog", None)
        lite = tree.sql(dialect="sqlite")
        con = sqlite3.connect(":memory:")
        try:
            used = {t.name.upper() for t in tree.find_all(exp.Table)}
            for full, df in self.tables.items():
                short = full.split(".")[-1]
                if short in used:
                    _to_sqlite(df).to_sql(short, con, index=False)
            out = pd.read_sql_query(lite, con)
        finally:
            con.close()
        out.columns = [str(c).upper() for c in out.columns]
        return out

    # -- frames shared by several queries
    def _ranked(self, df: pd.DataFrame | None = None) -> pd.DataFrame:
        df = self.ba if df is None else df
        ok = df["ABS_PCT_ERROR"].notna() & ~df["IS_OUTLIER"] & ~df["DQ_SUSPECT"] & ~df["IS_REGION"]
        return df[ok]

    def _season(self, df: pd.DataFrame, season: str | None) -> pd.DataFrame:
        return df if not season else df[df["SEASON"] == str(season).lower()]

    # -- Q1
    def _q1_ba_ranking(self, p: dict) -> pd.DataFrame:
        df = self._season(_between(self._ranked(), p["start_date"], p["end_date"]), p["season"])
        if p["local_hour"] is not None:
            df = df[df["HOUR_KEY"] == int(p["local_hour"])]
        if p["regime_key"] is not None:
            df = df[df["REGIME_KEY"] == int(p["regime_key"])]
        g = df.groupby(["BA_CODE", "BA_NAME", "REGION_CODE"])
        out = g.agg(
            N_HOURS=("ABS_PCT_ERROR", "size"),
            MEDIAN_APE=("ABS_PCT_ERROR", "median"),
            P90_APE=("ABS_PCT_ERROR", lambda s: s.quantile(0.9)),
            MAPE=("ABS_PCT_ERROR", "mean"),
            ERR=("ERROR_MW", "sum"),
            DEM=("DEMAND_MW", "sum"),
        ).reset_index()
        out = out[out["N_HOURS"] >= int(p["min_hours"])].copy()
        out["BIAS_PCT"] = out["ERR"] / out["DEM"].replace(0, np.nan)
        out["RANK_MEDIAN"] = _rank_desc(out["MEDIAN_APE"])
        out["RANK_P90"] = _rank_desc(out["P90_APE"])
        out = out.sort_values(["RANK_MEDIAN", "BA_CODE"])
        out["QUARTILE"] = _ntile(len(out), 4)
        out["VS_PEER_MEDIAN"] = out["MEDIAN_APE"] / out["MEDIAN_APE"].median()
        cols = [
            "BA_CODE",
            "BA_NAME",
            "REGION_CODE",
            "N_HOURS",
            "MEDIAN_APE",
            "P90_APE",
            "MAPE",
            "BIAS_PCT",
            "RANK_MEDIAN",
            "RANK_P90",
            "QUARTILE",
            "VS_PEER_MEDIAN",
        ]
        return out[cols]

    def _q1_heatmap(self, p: dict) -> pd.DataFrame:
        df = _between(self._ranked(), p["start_date"], p["end_date"])
        if p["regime_key"] is not None:
            df = df[df["REGIME_KEY"] == int(p["regime_key"])]
        if p["ba_code"]:
            df = df[df["BA_CODE"] == p["ba_code"]]
        out = (
            df.groupby(["SEASON", "HOUR_KEY"])
            .agg(
                N_HOURS=("ABS_PCT_ERROR", "size"),
                N_BAS=("BA_CODE", "nunique"),
                MEDIAN_APE=("ABS_PCT_ERROR", "median"),
                P90_APE=("ABS_PCT_ERROR", lambda s: s.quantile(0.9)),
            )
            .reset_index()
            .rename(columns={"HOUR_KEY": "LOCAL_HOUR"})
        )
        out["HOUR_RANK_IN_SEASON"] = (
            out.groupby("SEASON")["MEDIAN_APE"].rank(method="min", ascending=False).astype(int)
        )
        return out.sort_values(["SEASON", "LOCAL_HOUR"])

    def _q1_by_regime(self, p: dict) -> pd.DataFrame:
        df = _between(self._ranked(), p["start_date"], p["end_date"]).dropna(subset=["REGIME_KEY"])
        if p["ba_code"]:
            df = df[df["BA_CODE"] == p["ba_code"]]
        out = (
            df.groupby(["REGIME_KEY", "SEASON"])
            .agg(
                N_HOURS=("ABS_PCT_ERROR", "size"),
                MEDIAN_APE=("ABS_PCT_ERROR", "median"),
                P90_APE=("ABS_PCT_ERROR", lambda s: s.quantile(0.9)),
            )
            .reset_index()
        )
        out["REGIME_KEY"] = out["REGIME_KEY"].astype(int)
        out["REGIME_LABEL"] = out["REGIME_KEY"].map(REGIME_LABEL)
        out["SHARE_OF_HOURS"] = out["N_HOURS"] / out.groupby("SEASON")["N_HOURS"].transform("sum")
        cols = [
            "REGIME_KEY",
            "REGIME_LABEL",
            "SEASON",
            "N_HOURS",
            "MEDIAN_APE",
            "P90_APE",
            "SHARE_OF_HOURS",
        ]
        return out.sort_values(["SEASON", "REGIME_KEY"])[cols]

    def _q1_rolling(self, p: dict) -> pd.DataFrame:
        df = self.ba[(self.ba["BA_CODE"] == p["ba_code"]) & self.ba["ABS_PCT_ERROR"].notna()]
        df = df[~df["IS_OUTLIER"]]
        daily = df.groupby("DATE")["ABS_PCT_ERROR"].agg(N_HOURS="size", SUM_APE="sum")
        lo = max(pd.Timestamp(p["start_date"]), self.ba["DATE"].min())
        hi = min(pd.Timestamp(p["end_date"]), self.ba["DATE"].max())
        spine = pd.DataFrame({"DATE": pd.date_range(lo, hi, freq="D")})
        out = spine.merge(daily.reset_index(), on="DATE", how="left")
        out["DAILY_MAPE"] = out["SUM_APE"] / out["N_HOURS"]
        for col, n in (("ROLLING_30D_MAPE", 30), ("ROLLING_12M_MAPE", 365)):
            s = out["SUM_APE"].rolling(n, min_periods=1).sum()
            h = out["N_HOURS"].rolling(n, min_periods=1).sum()
            out[col] = s / h.replace(0, np.nan)
        out["N_HOURS"] = out["N_HOURS"].fillna(0).astype(int)
        out["DATE"] = out["DATE"].dt.date
        return out[["DATE", "N_HOURS", "DAILY_MAPE", "ROLLING_30D_MAPE", "ROLLING_12M_MAPE"]]

    def _q1_ny_zones(self, p: dict) -> pd.DataFrame:
        z_all = _between(self.zone, p["start_date"], p["end_date"])
        z = z_all[z_all["ABS_PCT_ERROR"].notna() & (z_all["ABS_PCT_ERROR"] <= 0.5)]
        sys = self.ba[(self.ba["BA_CODE"] == "NYIS") & self.ba["ABS_PCT_ERROR"].notna()]
        sys = sys[~sys["IS_OUTLIER"]][["HOUR_START_UTC", "ABS_PCT_ERROR"]]
        sys = sys.rename(columns={"ABS_PCT_ERROR": "SYS_APE"})
        full = z_all.dropna(subset=["ACTUAL_MW", "DA_FORECAST_MW"])
        zs = full.groupby("HOUR_START_UTC").agg(
            A=("ACTUAL_MW", "sum"), F=("DA_FORECAST_MW", "sum"), N=("ZONE_NAME", "size")
        )
        zs = zs[zs["N"] == len(ZONES)]
        zs["ZSUM_APE"] = (zs["F"] - zs["A"]).abs() / zs["A"]
        j = z.merge(sys, on="HOUR_START_UTC").merge(
            zs[["ZSUM_APE"]].reset_index(), on="HOUR_START_UTC", how="left"
        )
        out = (
            j.groupby("ZONE_NAME")
            .agg(
                N_HOURS=("ABS_PCT_ERROR", "size"),
                MAPE=("ABS_PCT_ERROR", "mean"),
                MEDIAN_APE=("ABS_PCT_ERROR", "median"),
                P90_APE=("ABS_PCT_ERROR", lambda s: s.quantile(0.9)),
                ERR=("ERROR_MW", "sum"),
                ACT=("ACTUAL_MW", "sum"),
                SYSTEM_MAPE_EIA=("SYS_APE", "mean"),
                SYSTEM_MAPE_ZONESUM=("ZSUM_APE", "mean"),
            )
            .reset_index()
        )
        out["BIAS_PCT"] = out["ERR"] / out["ACT"]
        out["RATIO_TO_SYSTEM"] = out["MAPE"] / out["SYSTEM_MAPE_EIA"]
        out["RANK_MAPE"] = _rank_desc(out["MAPE"])
        cols = [
            "ZONE_NAME",
            "N_HOURS",
            "MAPE",
            "MEDIAN_APE",
            "P90_APE",
            "BIAS_PCT",
            "SYSTEM_MAPE_EIA",
            "SYSTEM_MAPE_ZONESUM",
            "RATIO_TO_SYSTEM",
            "RANK_MAPE",
        ]
        return out.sort_values(["RANK_MAPE", "ZONE_NAME"])[cols]

    # -- Q2
    def _weather(self, p: dict) -> pd.DataFrame:
        df = _between(self._ranked(), p["start_date"], p["end_date"])
        df = df.dropna(subset=["TEMP_ERA5_F", "TEMP_FORECAST_F"])
        return self._season(df, p.get("season"))

    def _q2_temp_bins(self, p: dict) -> pd.DataFrame:
        df = self._weather(p)
        if p["ba_code"]:
            df = df[df["BA_CODE"] == p["ba_code"]]
        te = (df["TEMP_FORECAST_F"] - df["TEMP_ERA5_F"]).abs()
        edges = [0, 1, 2, 4, 6, 10, np.inf]
        labels = ["0-1F", "1-2F", "2-4F", "4-6F", "6-10F", ">=10F"]
        key = pd.cut(te, edges, right=False, labels=range(1, 7)).astype(int)
        d = pd.DataFrame({"BIN_KEY": key, "TE": te, "APE": df["ABS_PCT_ERROR"]})
        out = (
            d.groupby("BIN_KEY")
            .agg(
                N_HOURS=("APE", "size"),
                MEAN_ABS_TEMP_ERR_F=("TE", "mean"),
                MEAN_APE=("APE", "mean"),
                MEDIAN_APE=("APE", "median"),
                P90_APE=("APE", lambda s: s.quantile(0.9)),
            )
            .reset_index()
            .sort_values("BIN_KEY")
        )
        out["BIN_LABEL"] = out["BIN_KEY"].map(dict(zip(range(1, 7), labels, strict=True)))
        out["SHARE_OF_HOURS"] = out["N_HOURS"] / out["N_HOURS"].sum()
        out["LIFT_VS_FIRST_BIN"] = out["MEAN_APE"] / out["MEAN_APE"].iloc[0]
        cols = [
            "BIN_KEY",
            "BIN_LABEL",
            "N_HOURS",
            "SHARE_OF_HOURS",
            "MEAN_ABS_TEMP_ERR_F",
            "MEAN_APE",
            "MEDIAN_APE",
            "P90_APE",
            "LIFT_VS_FIRST_BIN",
        ]
        return out[cols]

    def _q2_ba_regression(self, p: dict) -> pd.DataFrame:
        df = self._weather(p)
        rows = []
        for (code, name), g in df.groupby(["BA_CODE", "BA_NAME"]):
            if len(g) < int(p["min_hours"]):
                continue
            te = g["TEMP_FORECAST_F"] - g["TEMP_ERA5_F"]
            signed = g["ERROR_MW"] / g["DEMAND_MW"]
            s_abs, r2_abs, c_abs = _regr(g["ABS_PCT_ERROR"], te.abs())
            s_sig, r2_sig, c_sig = _regr(signed, te)
            rows.append(
                {
                    "BA_CODE": code,
                    "BA_NAME": name,
                    "N_HOURS": len(g),
                    "MEAN_ABS_TEMP_ERR_F": te.abs().mean(),
                    "MAPE": g["ABS_PCT_ERROR"].mean(),
                    "SLOPE_ABS_PER_F": s_abs,
                    "R2_ABS": r2_abs,
                    "CORR_ABS": c_abs,
                    "SLOPE_SIGNED_PER_F": s_sig,
                    "R2_SIGNED": r2_sig,
                    "CORR_SIGNED": c_sig,
                }
            )
        out = pd.DataFrame(rows, columns=_cols("q2_ba_regression")[:-1])
        out["RANK_R2"] = _rank_desc(out["R2_SIGNED"]) if len(out) else []
        return out.sort_values(["RANK_R2", "BA_CODE"])

    def _q2_miss_hours(self, p: dict) -> pd.DataFrame:
        hist = self.ba[self.ba["ABS_PCT_ERROR"].notna() & ~self.ba["IS_OUTLIER"]]
        ev = self._weather(p).copy()
        ev["NORM"] = _norm_join(ev, hist, "BA_CODE")
        ev = ev[ev["NORM"].notna()]
        ev["TE"] = (ev["TEMP_FORECAST_F"] - ev["TEMP_ERA5_F"]).abs()
        ev["MISS"] = ev["ABS_PCT_ERROR"] > ev["NORM"]
        ev["BIG"] = (ev["TE"] >= float(p["big_temp_err_f"])).astype(float)
        rows = []
        for (code, name), g in ev.groupby(["BA_CODE", "BA_NAME"]):
            if len(g) < int(p["min_hours"]):
                continue
            m, n = g[g["MISS"]], g[~g["MISS"]]
            rows.append(
                {
                    "BA_CODE": code,
                    "BA_NAME": name,
                    "N_HOURS": len(g),
                    "N_MISS": len(m),
                    "MISS_RATE": len(m) / len(g),
                    "MEAN_ABS_TEMP_ERR_MISS": m["TE"].mean(),
                    "MEAN_ABS_TEMP_ERR_NORMAL": n["TE"].mean(),
                    "TEMP_ERR_LIFT": m["TE"].mean() / n["TE"].mean(),
                    "SHARE_BIG_TEMP_ERR_MISS": m["BIG"].mean(),
                    "SHARE_BIG_TEMP_ERR_NORMAL": n["BIG"].mean(),
                }
            )
        out = pd.DataFrame(rows, columns=_cols("q2_miss_hours")[:-1])
        out["RANK_LIFT"] = _rank_desc(out["TEMP_ERR_LIFT"]) if len(out) else []
        return out.sort_values(["RANK_LIFT", "BA_CODE"])

    # -- Q3
    def _q3_zone_cost(self, p: dict) -> pd.DataFrame:
        z = _between(self.zone, p["start_date"], p["end_date"])
        z = z[z["ABS_PCT_ERROR"].notna() & (z["ABS_PCT_ERROR"] <= 0.5) & z["RT_MINUS_DA"].notna()]
        z = z.copy()
        z["P90"] = z.groupby("ZONE_NAME")["ABS_PCT_ERROR"].transform(lambda s: s.quantile(0.9))
        z["MISS"] = z["ABS_PCT_ERROR"] > z["P90"]
        z["COST"] = z["ERROR_MW"].abs() * z["RT_MINUS_DA"].abs()
        rows = []
        for zone, g in z.groupby("ZONE_NAME"):
            m, n = g[g["MISS"]], g[~g["MISS"]]
            rows.append(
                {
                    "ZONE_NAME": zone,
                    "MISS_THRESHOLD_APE": g["P90"].max(),
                    "N_MISS_HOURS": len(m),
                    "N_NORMAL_HOURS": len(n),
                    "AVG_GAP_MISS": m["RT_MINUS_DA"].mean(),
                    "AVG_GAP_NORMAL": n["RT_MINUS_DA"].mean(),
                    "AVG_ABS_GAP_MISS": m["RT_MINUS_DA"].abs().mean(),
                    "AVG_ABS_GAP_NORMAL": n["RT_MINUS_DA"].abs().mean(),
                    "AVG_GAP_UNDER_MISS": m.loc[m["ERROR_MW"] < 0, "RT_MINUS_DA"].mean(),
                    "AVG_GAP_OVER_MISS": m.loc[m["ERROR_MW"] > 0, "RT_MINUS_DA"].mean(),
                    "COST_USD_MISS": m["COST"].sum(),
                    "COST_USD_NORMAL": n["COST"].sum(),
                    "COST_PER_MISS_HOUR": m["COST"].sum() / len(m) if len(m) else np.nan,
                    "COST_PER_NORMAL_HOUR": n["COST"].sum() / len(n) if len(n) else np.nan,
                }
            )
        out = pd.DataFrame(rows, columns=_cols("q3_zone_cost"))
        return out.sort_values(["COST_USD_MISS", "ZONE_NAME"], ascending=[False, True])

    def _q3_node_cost(self, p: dict) -> pd.DataFrame:
        sys = self.ba[(self.ba["BA_CODE"] == "NYIS") & self.ba["ABS_PCT_ERROR"].notna()]
        sys = _between(sys[~sys["IS_OUTLIER"]], p["start_date"], p["end_date"])
        sys = sys.assign(MISS=sys["ABS_PCT_ERROR"] > sys["ABS_PCT_ERROR"].quantile(0.9))
        j = self.node.merge(sys[["HOUR_START_UTC", "MISS"]], on="HOUR_START_UTC")
        rows = []
        for (ptid, name, level), g in j.groupby(["PTID", "NODE_NAME", "LEVEL"]):
            m, n = g[g["MISS"]], g[~g["MISS"]]
            if not len(m) or not len(n):
                continue
            rows.append(
                {
                    "PTID": ptid,
                    "NODE_NAME": name,
                    "LEVEL": level,
                    "N_MISS_HOURS": len(m),
                    "N_NORMAL_HOURS": len(n),
                    "AVG_RT_MISS": m["RT_LBMP_AVG"].mean(),
                    "AVG_RT_NORMAL": n["RT_LBMP_AVG"].mean(),
                    "SPREAD": m["RT_LBMP_AVG"].mean() - n["RT_LBMP_AVG"].mean(),
                    "CONGESTION_SPREAD": m["RT_MCC_AVG"].mean() - n["RT_MCC_AVG"].mean(),
                }
            )
        out = pd.DataFrame(rows, columns=_cols("q3_node_cost"))
        out = out.reindex(out["SPREAD"].abs().sort_values(ascending=False).index)
        return out.head(int(p["limit_nodes"]))

    # -- Q4
    def _q4_live(self, p: dict) -> pd.DataFrame:
        live = _live_rows(self.ba, self.zone, int(p["hours"]))
        a = self.alerts[
            ["ENTITY_TYPE", "ENTITY", "HOUR_START_UTC", "NORM_P90", "FIRST_ALERTED_UTC"]
        ]
        live = live.merge(a, on=["ENTITY_TYPE", "ENTITY", "HOUR_START_UTC"], how="left")
        live["IS_ALERT"] = live["FIRST_ALERTED_UTC"].notna()
        live["NORM_P90"] = live["NORM_P90"].fillna(live["NORM_CALC"])
        live["RATIO"] = live["ABS_PCT_ERROR"] / live["NORM_P90"]
        live["SEVERITY"] = _severity(live["RATIO"], float(p["alert_ratio"])).where(
            live["IS_ALERT"], None
        )
        live["IS_OVER_NORM"] = (
            (live["ABS_PCT_ERROR"] > live["NORM_P90"]) & ~live["IS_OUTLIER"]
        ).fillna(False)
        if p["entity_type"]:
            live = live[live["ENTITY_TYPE"] == p["entity_type"]]
        return live.sort_values(["ENTITY_TYPE", "ENTITY", "HOUR_START_UTC"])[_cols("q4_live")]

    def _q4_alerts(self, p: dict) -> pd.DataFrame:
        a = self.alerts
        if a.empty:
            return pd.DataFrame(columns=_cols("q4_alerts"))
        last = a["HOUR_START_UTC"].max()
        a = a[a["HOUR_START_UTC"] > last - pd.Timedelta(hours=int(p["hours"]))].copy()
        names = dict(zip([b[0] for b in BAS], [b[1] for b in BAS], strict=True))
        a["ENTITY_NAME"] = [
            names.get(e, e) if t == "ba" else e
            for t, e in zip(a["ENTITY_TYPE"], a["ENTITY"], strict=True)
        ]
        a["REGIME_LABEL"] = a["REGIME_KEY"].map(REGIME_LABEL)
        a["SEVERITY"] = _severity(a["RATIO"], float(p["alert_ratio"]))
        a["ALERT_RANK"] = a.groupby("ENTITY_TYPE")["RATIO"].rank(method="min", ascending=False)
        a["ALERT_RANK"] = a["ALERT_RANK"].astype(int)
        a = a.sort_values(["HOUR_START_UTC", "RATIO"], ascending=[False, False])
        return a[_cols("q4_alerts")]

    # -- overview / reference
    def _overview_kpis(self, p: dict) -> pd.DataFrame:
        ok = self._ranked()
        s = self.stream_batches
        last_alert = self.alerts["HOUR_START_UTC"].max()
        recent = self.alerts[self.alerts["HOUR_START_UTC"] > last_alert - pd.Timedelta(hours=24)]
        is_alert = recent["RATIO"] >= float(p["alert_ratio"])
        row = {
            "N_BAS": self.ba["BA_CODE"].nunique(),
            "N_BA_HOURS": len(self.ba),
            "FIRST_HOUR_UTC": self.ba["HOUR_START_UTC"].min(),
            "LAST_HOUR_UTC": self.ba.loc[self.ba["DEMAND_MW"].notna(), "HOUR_START_UTC"].max(),
            "MEDIAN_APE": ok["ABS_PCT_ERROR"].median(),
            "N_DQ_SUSPECT_BAS": self.ba.loc[self.ba["DQ_SUSPECT"], "BA_CODE"].nunique(),
            "N_ZONE_HOURS": len(self.zone),
            "ALERTS_LAST_24H": int(is_alert.sum()),
            "ELEVATED_LAST_24H": int((~is_alert).sum()),
            "LAST_BATCH_UTC": s["PROCESSED_UTC"].max(),
            "LAST_LAG_SECONDS": s.sort_values("PROCESSED_UTC")["LAG_SECONDS"].iloc[-1],
        }
        return pd.DataFrame([row])

    def _overview_by_year(self, p: dict) -> pd.DataFrame:
        out = (
            self._ranked()
            .groupby("YEAR")
            .agg(
                N_HOURS=("ABS_PCT_ERROR", "size"),
                N_BAS=("BA_CODE", "nunique"),
                MEDIAN_APE=("ABS_PCT_ERROR", "median"),
                P90_APE=("ABS_PCT_ERROR", lambda s: s.quantile(0.9)),
            )
            .reset_index()
        )
        out["YOY_CHANGE"] = out["MEDIAN_APE"].diff()
        return out

    def _list_bas(self, p: dict) -> pd.DataFrame:
        g = self.ba.groupby("BA_CODE").agg(
            N_HOURS=("HOUR_START_UTC", "size"),
            N_FORECAST_HOURS=("FORECAST_MW", "count"),
            FIRST_HOUR_UTC=("HOUR_START_UTC", "min"),
            LAST_HOUR_UTC=("HOUR_START_UTC", "max"),
            DQ_SUSPECT=("DQ_SUSPECT", "any"),
        )
        dim = pd.DataFrame(
            [(c, n, r, tz, True, False) for c, n, r, tz, *_ in BAS],
            columns=[
                "BA_CODE",
                "BA_NAME",
                "REGION_CODE",
                "TIME_ZONE",
                "PUBLISHES_FORECAST",
                "IS_RETIRED",
            ],
        )
        return dim.merge(g.reset_index(), on="BA_CODE", how="left").sort_values("BA_CODE")

    def _ba_profile(self, p: dict) -> pd.DataFrame:
        df = self.ba[self.ba["BA_CODE"] == p["ba_code"]]
        ok = df[df["ABS_PCT_ERROR"].notna() & ~df["IS_OUTLIER"]]

        def stats(d: pd.DataFrame, o: pd.DataFrame, season: str) -> dict:
            valid = o.dropna(subset=["ERROR_MW"])
            return {
                "SEASON": season,
                "N_HOURS": len(d),
                "SHARE_NO_FORECAST": d["FORECAST_MW"].isna().mean() if len(d) else np.nan,
                "N_OUTLIER_HOURS": int(d["IS_OUTLIER"].sum()),
                "MAPE": o["ABS_PCT_ERROR"].mean(),
                "MEDIAN_APE": _q(o["ABS_PCT_ERROR"], 0.5),
                "P90_APE": _q(o["ABS_PCT_ERROR"], 0.9),
                "BIAS_PCT": valid["ERROR_MW"].sum() / valid["DEMAND_MW"].sum()
                if len(valid)
                else np.nan,
                "DQ_SUSPECT": bool(d["DQ_SUSPECT"].any()),
            }

        if df.empty:
            return pd.DataFrame(columns=_cols("ba_profile"))
        rows = [stats(df, ok, "all")]
        for season in sorted(df["SEASON"].unique()):
            d, o = df[df["SEASON"] == season], ok[ok["SEASON"] == season]
            r = stats(d, o, season)
            by_h = o.groupby("HOUR_KEY")["ABS_PCT_ERROR"].mean()
            r["WORST_LOCAL_HOUR"] = int(by_h.idxmax()) if len(by_h) else None
            r["WORST_HOUR_MAPE"] = by_h.max() if len(by_h) else np.nan
            rows.append(r)
        return pd.DataFrame(rows, columns=_cols("ba_profile"))

    # -- checks
    def _check_rows_per_year(self, p: dict) -> pd.DataFrame:
        rows = []
        for table, df, ent in (
            ("FACT_BA_HOUR", self.ba, "BA_CODE"),
            ("FACT_NYISO_ZONE_HOUR", self.zone, "PTID"),
        ):
            for year, g in df.groupby(df["HOUR_START_UTC"].dt.year):
                span = (
                    int(
                        (g["HOUR_START_UTC"].max() - g["HOUR_START_UTC"].min())
                        / pd.Timedelta(hours=1)
                    )
                    + 1
                )  # noqa: E501
                n_ent = g[ent].nunique()
                dup = len(g) - len(g.drop_duplicates([ent, "HOUR_START_UTC"]))
                rows.append(
                    [
                        table,
                        year,
                        len(g),
                        n_ent,
                        n_ent * span,
                        len(g) / (n_ent * span),
                        dup,
                        dup == 0,
                    ]
                )
        return pd.DataFrame(rows, columns=_cols("check_rows_per_year"))

    def _check_null_shares(self, p: dict) -> pd.DataFrame:
        b, z = self.ba, self.zone
        spec = [
            ("FACT_BA_HOUR", "DEMAND_MW null", b["DEMAND_MW"].isna().mean(), 0.20),
            ("FACT_BA_HOUR", "FORECAST_MW null", b["FORECAST_MW"].isna().mean(), 0.25),
            ("FACT_BA_HOUR", "ABS_PCT_ERROR null", b["ABS_PCT_ERROR"].isna().mean(), 0.30),
            ("FACT_BA_HOUR", "TEMP_ACTUAL_F null", b["TEMP_ACTUAL_F"].isna().mean(), None),
            ("FACT_BA_HOUR", "TEMP_FORECAST_F null", b["TEMP_FORECAST_F"].isna().mean(), None),
            ("FACT_BA_HOUR", "TEMP_ERA5_F null", b["TEMP_ERA5_F"].isna().mean(), None),
            ("FACT_BA_HOUR", "IS_OUTLIER share", b["IS_OUTLIER"].mean(), 0.05),
            ("FACT_BA_HOUR", "DQ_SUSPECT share", b["DQ_SUSPECT"].mean(), 0.20),
            ("FACT_NYISO_ZONE_HOUR", "ACTUAL_MW null", z["ACTUAL_MW"].isna().mean(), 0.05),
            (
                "FACT_NYISO_ZONE_HOUR",
                "DA_FORECAST_MW null",
                z["DA_FORECAST_MW"].isna().mean(),
                0.10,
            ),  # noqa: E501
            ("FACT_NYISO_ZONE_HOUR", "RT_MINUS_DA null", z["RT_MINUS_DA"].isna().mean(), None),
        ]
        out = pd.DataFrame(spec, columns=["TABLE_NAME", "MEASURE", "SHARE", "EXPECTED_MAX"])
        out["PASSED"] = [
            None if pd.isna(m) else bool(s <= m)
            for s, m in zip(out["SHARE"], out["EXPECTED_MAX"], strict=True)
        ]
        return out.sort_values(["TABLE_NAME", "MEASURE"])

    def _check_region_day_sum(self, p: dict) -> pd.DataFrame:
        b = self.ba
        last = b.loc[b["DEMAND_MW"].notna(), "HOUR_START_UTC"].max().normalize()
        check = pd.Timestamp(p["check_date"]) if p["check_date"] else last - pd.Timedelta(days=1)
        w = b[
            (b["HOUR_START_UTC"] >= check - pd.Timedelta(days=13))
            & (b["HOUR_START_UTC"] < check + pd.Timedelta(days=1))
        ].copy()
        w["UTC_DAY"] = w["HOUR_START_UTC"].dt.normalize()
        d = (
            w.groupby(["REGION_CODE", "UTC_DAY"])
            .agg(
                N_BAS=("BA_CODE", "nunique"),
                N_ROWS=("BA_CODE", "size"),
                MISSING_DEMAND_HOURS=("DEMAND_MW", lambda s: int(s.isna().sum())),
                DEMAND_MWH=("DEMAND_MW", "sum"),
                FORECAST_MWH=("FORECAST_MW", "sum"),
            )
            .reset_index()
            .sort_values(["REGION_CODE", "UTC_DAY"])
        )
        d["EXPECTED_ROWS"] = d["N_BAS"] * 24
        d["DEMAND_MWH_WEEK_BEFORE"] = d.groupby("REGION_CODE")["DEMAND_MWH"].shift(7)
        d["CHANGE_VS_WEEK_BEFORE"] = d["DEMAND_MWH"] / d["DEMAND_MWH_WEEK_BEFORE"] - 1
        d["PASSED"] = (d["N_ROWS"] == d["EXPECTED_ROWS"]) & (
            d["CHANGE_VS_WEEK_BEFORE"].abs().fillna(0) <= 0.25
        )
        d = d[d["UTC_DAY"] > check - pd.Timedelta(days=7)].copy()
        d["UTC_DAY"] = d["UTC_DAY"].dt.date
        return d[_cols("check_region_day_sum")]

    def _check_eia_vs_nyiso_day(self, p: dict) -> pd.DataFrame:
        z = self.zone[self.zone["ACTUAL_MW"].notna()]
        last = z["HOUR_START_UTC"].max().normalize()
        start = pd.Timestamp(p["start_date"]) if p["start_date"] else last - pd.Timedelta(days=13)
        end = pd.Timestamp(p["end_date"]) if p["end_date"] else last
        z = z[(z["HOUR_START_UTC"] >= start) & (z["HOUR_START_UTC"] < end + pd.Timedelta(days=1))]
        n = z.groupby("HOUR_START_UTC").agg(
            ACTUAL_MW=("ACTUAL_MW", "sum"), DA=("DA_FORECAST_MW", "sum"), NZ=("ZONE_NAME", "size")
        )
        e = self.ba[(self.ba["BA_CODE"] == "NYIS") & self.ba["DEMAND_MW"].notna()]
        h = e.merge(n.reset_index(), on="HOUR_START_UTC")
        h["UTC_DAY"] = h["HOUR_START_UTC"].dt.date
        d = (
            h.groupby("UTC_DAY")
            .agg(
                N_HOURS=("HOUR_START_UTC", "size"),
                MIN_ZONES=("NZ", "min"),
                EIA_DEMAND_MWH=("DEMAND_MW", "sum"),
                NYISO_ZONES_MWH=("ACTUAL_MW", "sum"),
                EF=("FORECAST_MW", "sum"),
                NF=("DA", "sum"),
            )
            .reset_index()
        )
        d["DEMAND_DIFF_PCT"] = d["NYISO_ZONES_MWH"] / d["EIA_DEMAND_MWH"] - 1
        d["FORECAST_DIFF_PCT"] = d["NF"] / d["EF"] - 1
        d["PASSED"] = d["DEMAND_DIFF_PCT"].abs() <= 0.02
        return d[_cols("check_eia_vs_nyiso_day")]

    def _check_example_hour(self, p: dict) -> pd.DataFrame:
        df = self.ba[self.ba["BA_CODE"] == p["ba_code"]]
        if p["hour_start_utc"]:
            df = df[df["HOUR_START_UTC"] == pd.Timestamp(p["hour_start_utc"])]
        else:
            df = df[(df["DEMAND_MW"] > 0) & df["FORECAST_MW"].notna() & df["TEMP_ACTUAL_F"].notna()]
        if df.empty:
            return pd.DataFrame(columns=_cols("check_example_hour"))
        r = df.sort_values("HOUR_START_UTC").iloc[-1]
        local_h = r["HOUR_START_UTC"].tz_localize("UTC").tz_convert(r["TIME_ZONE"]).hour
        err = r["FORECAST_MW"] - r["DEMAND_MW"]
        ape = abs(err) / r["DEMAND_MW"]
        reg = regime_of(pd.Series([r["TEMP_ACTUAL_F"]])).iloc[0]
        row = {
            "BA_CODE": r["BA_CODE"],
            "BA_NAME": r["BA_NAME"],
            "HOUR_START_UTC": r["HOUR_START_UTC"],
            "HOUR_END_UTC": r["HOUR_END_UTC"],
            "HOUR_END_OK": r["HOUR_END_UTC"] == r["HOUR_START_UTC"] + pd.Timedelta(hours=1),
            "LOCAL_HOUR": int(r["HOUR_KEY"]),
            "LOCAL_HOUR_RECOMPUTED": local_h,
            "LOCAL_HOUR_OK": int(r["HOUR_KEY"]) == local_h,
            "DEMAND_MW": r["DEMAND_MW"],
            "FORECAST_MW": r["FORECAST_MW"],
            "ERROR_MW": r["ERROR_MW"],
            "ERROR_MW_RECOMPUTED": err,
            "ERROR_OK": abs(r["ERROR_MW"] - err) < 0.001,
            "ABS_PCT_ERROR": r["ABS_PCT_ERROR"],
            "APE_RECOMPUTED": ape,
            "APE_OK": abs(r["ABS_PCT_ERROR"] - ape) < 1e-9,
            "IS_OUTLIER": bool(r["IS_OUTLIER"]),
            "OUTLIER_OK": bool(r["IS_OUTLIER"]) == (ape > 0.5),
            "TEMP_ACTUAL_F": r["TEMP_ACTUAL_F"],
            "TEMP_FORECAST_F": r["TEMP_FORECAST_F"],
            "REGIME_KEY": r["REGIME_KEY"],
            "REGIME_KEY_RECOMPUTED": reg,
            "REGIME_LABEL": REGIME_LABEL.get(int(reg)) if pd.notna(reg) else None,
            "REGIME_OK": r["REGIME_KEY"] == reg,
        }
        return pd.DataFrame([row])

    def _check_temp_sources(self, p: dict) -> pd.DataFrame:
        rows = []
        for (code, name), g in self.ba.groupby(["BA_CODE", "BA_NAME"]):
            diff = g["TEMP_ACTUAL_F"] - g["TEMP_ERA5_F"]
            both = g[diff.notna()]
            if both.empty:
                continue
            rows.append(
                [
                    code,
                    name,
                    len(g),
                    int(g["TEMP_ACTUAL_F"].notna().sum()),
                    int(g["TEMP_ERA5_F"].notna().sum()),
                    len(both),
                    diff.mean(),
                    diff.std(),
                    diff.abs().mean(),
                    both["TEMP_ACTUAL_F"].corr(both["TEMP_ERA5_F"]),
                ]
            )
        out = pd.DataFrame(rows, columns=_cols("check_temp_sources"))
        out["_K"] = out["MEAN_DIFF_F"].abs()
        return out.sort_values(["_K", "BA_CODE"], ascending=[False, True]).drop(columns="_K")

    def _check_key_uniqueness(self, p: dict) -> pd.DataFrame:
        b = self.ba
        rows = [
            ("BA codes with != 1 IS_LATEST DIM_BA row", 0),
            ("IS_LATEST DIM_BA rows that are not the newest version", 0),
            ("BA codes with > 1 IS_CURRENT DIM_BA row", 0),
            ("Overlapping DIM_BA versions", 0),
            (
                "Duplicate FACT_BA_HOUR keys (BA_CODE, hour)",
                len(b) - len(b.drop_duplicates(["BA_CODE", "HOUR_START_UTC"])),
            ),
            ("Fact rows lost or multiplied by the latest-version join", 0),
            ("Fact hours on a DIM_BA version not valid at that hour", 0),
            ("Fact hours on the unknown BA (BA_SK = -1)", 0),
            ("Regional totals in FACT_BA_HOUR", int(b["IS_REGION"].sum())),
            (  # the demo zone facts carry PTID, which is one to one with ZONE
                "Duplicate FACT_NYISO_ZONE_HOUR keys (ZONE, hour)",
                len(self.zone) - len(self.zone.drop_duplicates(["PTID", "HOUR_START_UTC"])),
            ),
            ("DIM_TEMP_REGIME rows != 7 or bands not contiguous", 0),
        ]
        out = pd.DataFrame(rows, columns=["CHECK_NAME", "VALUE"])
        out["EXPECTED"] = 0
        return out

    def _check_reconciliation(self, p: dict) -> pd.DataFrame:
        r = self.reconciliation.sort_values("CHECKED_AT", ascending=False)
        r = r.assign(N_RUNS=r.groupby("CHECK_NAME")["CHECK_NAME"].transform("size"))
        r = r.drop_duplicates("CHECK_NAME")
        return r.sort_values(["PASSED", "CHECK_NAME"])[_cols("check_reconciliation")]

    def _check_stream_batches(self, p: dict) -> pd.DataFrame:
        s = self.stream_batches
        last = s["PROCESSED_UTC"].max()
        s = s[s["PROCESSED_UTC"] > last - pd.Timedelta(hours=int(p["hours"]))].copy()
        s["HOUR_UTC"] = s["PROCESSED_UTC"].dt.floor("h")
        out = (
            s.groupby(["STREAM", "HOUR_UTC"])
            .agg(
                N_BATCHES=("BATCH_ID", "size"),
                ROWS_IN=("ROWS_IN", "sum"),
                ROWS_INSERTED=("ROWS_INSERTED", "sum"),
                ROWS_UPDATED=("ROWS_UPDATED", "sum"),
                MAX_EVENT_UTC=("MAX_EVENT_UTC", "max"),
                AVG_LAG_SECONDS=("LAG_SECONDS", "mean"),
                MAX_LAG_SECONDS=("LAG_SECONDS", "max"),
            )
            .reset_index()
        )
        return out

    def _pipeline_status(self, p: dict) -> pd.DataFrame:
        s = self.stream_batches
        last = s["PROCESSED_UTC"].max()
        recent = s[s["PROCESSED_UTC"] > last - pd.Timedelta(hours=1)]
        measured = s[s["MAX_EVENT_UTC"] <= s["PROCESSED_UTC"]]  # not day-ahead / look-ahead
        lag = float(measured.sort_values("PROCESSED_UTC")["LAG_SECONDS"].iloc[-1])
        log = self.tables["OPS.LOAD_LOG"]
        ok = log[log["ROWS_MERGED"].notna()]
        last_load = ok["LOADED_AT"].max()
        merged = ok.loc[ok["LOADED_AT"] > last_load - pd.Timedelta(hours=1), "ROWS_MERGED"].sum()
        served = max(
            self.ba.loc[self.ba["DEMAND_MW"].notna(), "HOUR_START_UTC"].max(),
            self.zone.loc[self.zone["ACTUAL_MW"].notna(), "HOUR_START_UTC"].max(),
        )
        flagged = int((self.alerts["HOUR_START_UTC"] > served - pd.Timedelta(hours=24)).sum())
        rows = [
            (1, "Sources to landing", "Cloud Run pollers, Cloud Storage, Pub/Sub",
             measured["MAX_EVENT_UTC"].max(), recent["STREAM"].nunique(),
             "feeds that delivered data in the last hour", None),
            (2, "Processing", "Databricks Structured Streaming", last,
             int(recent["ROWS_IN"].sum()), "rows processed in the last hour", lag),
            (3, "Warehouse load", "Snowflake MERGE task", last_load, int(merged),
             "rows merged in the last hour", None),
            (4, "Serving", "Streamlit and Claude (MCP)", served, flagged,
             "flagged hours on the live panel (24 h)", None),
        ]  # fmt: skip
        return pd.DataFrame(rows, columns=_cols("pipeline_status"))

    # -- ops tables
    @cached_property
    def stream_batches(self) -> pd.DataFrame:
        rng = np.random.default_rng(SEED + 1)
        rows = []
        end = ANCHOR + pd.Timedelta(minutes=50)
        for stream, step, rows_mean in (
            ("nyiso_pal", 5, 40),
            ("nyiso_lbmp", 5, 900),
            ("eia_region_data", 60, 3500),
        ):
            times = pd.date_range(end - pd.Timedelta(hours=LIVE_HOURS), end, freq=f"{step}min")
            for i, t in enumerate(times):
                n_in = int(rng.poisson(rows_mean))
                ins = int(n_in * 0.3)
                lag = float(rng.gamma(4, 200 if stream == "eia_region_data" else 60))
                rows.append(
                    [stream, i + 1, t, n_in, ins, n_in - ins, t - pd.Timedelta(seconds=lag), lag]
                )
        return pd.DataFrame(rows, columns=list(TABLES["DW.FACT_STREAM_BATCH"]))

    @cached_property
    def reconciliation(self) -> pd.DataFrame:
        t = ANCHOR + pd.Timedelta(hours=1)
        n_ba, n_z = len(self.ba), len(self.zone)
        dem = float(self.ba["DEMAND_MW"].sum())
        rows = [
            (
                "ba_hour.rows",
                "demo-run-1",
                n_ba - 24,
                n_ba - 24,
                0,
                True,
                t - pd.Timedelta(hours=6),
            ),  # noqa: E501
            ("ba_hour.rows", "demo-run-2", n_ba, n_ba, 0, True, t),
            ("ba_hour.sum_demand_mw", "demo-run-2", dem, dem, 0.0, True, t),
            ("nyiso_zone_hour.rows", "demo-run-2", n_z, n_z, 0, True, t),
            ("live_alerts.rows", "demo-run-2", len(self.alerts), len(self.alerts), 0, True, t),
        ]
        return pd.DataFrame(rows, columns=list(TABLES["OPS.RECONCILIATION"]))


def _cols(name: str) -> list[str]:
    """Output columns of a registered SQL file (its top-level SELECT list)."""
    return output_columns(queries.sql_text(name))


def output_columns(sql: str) -> list[str]:
    import sqlglot

    tree = sqlglot.parse_one(sql, read="snowflake")
    return [c.upper() for c in tree.named_selects]


def _to_sqlite(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    for c in out.columns:
        if pd.api.types.is_datetime64_any_dtype(out[c]):
            out[c] = out[c].dt.strftime("%Y-%m-%d %H:%M:%S")
        elif out[c].dtype == object and len(out) and isinstance(out[c].iloc[0], dt.date):
            out[c] = out[c].astype(str)
        elif str(out[c].dtype) in ("Int64", "boolean"):
            out[c] = out[c].astype(object).where(out[c].notna(), None)
    return out


def build_star(db: DemoDB) -> dict[str, pd.DataFrame]:
    """The demo data as the contract's star tables (exact column lists from dw_schema)."""
    big = pd.Timestamp("9999-12-31")
    dim_rows, sk = [], 0
    for code, name, region, tz, *_ in BAS:
        sk += 1
        if code == SCD2_BA:
            dim_rows.append(
                [
                    sk,
                    code,
                    SCD2_OLD_NAME,
                    region,
                    tz,
                    True,
                    False,
                    pd.Timestamp("2015-01-01"),
                    SCD2_CHANGE,
                    False,
                    False,
                ]
            )
            sk += 1
            dim_rows.append([sk, code, name, region, tz, True, False, SCD2_CHANGE, big, True, True])
        else:
            dim_rows.append(
                [
                    sk,
                    code,
                    name,
                    region,
                    tz,
                    True,
                    False,
                    pd.Timestamp("2015-01-01"),
                    big,
                    True,
                    True,
                ]
            )
    unknown_from = pd.Timestamp("1900-01-01")
    dim_rows.append([-1, "?", "Unknown", None, None, None, None, unknown_from, big, True, True])
    dim_ba = pd.DataFrame(dim_rows, columns=list(TABLES["DW.DIM_BA"]))

    ba = db.ba.copy()
    ver = dim_ba[["BA_SK", "BA_CODE", "VALID_FROM", "VALID_TO"]]
    ba = ba.merge(ver, on="BA_CODE")
    ba = ba[(ba["VALID_FROM"] <= ba["HOUR_START_UTC"]) & (ba["HOUR_START_UTC"] < ba["VALID_TO"])]
    ba["REVISION_COUNT"] = 0
    ba["SOURCE"] = np.where(ba["HOUR_START_UTC"] > ANCHOR - pd.Timedelta(days=3), "api", "bulk")
    ba["UPDATED_UTC"] = ANCHOR + pd.Timedelta(minutes=50)
    ba["LOCAL_DATE"] = ba["DATE"].dt.date
    ba["LOCAL_HOUR"] = ba["HOUR_KEY"]
    fact_ba = ba[list(TABLES["DW.FACT_BA_HOUR"])].reset_index(drop=True)

    dim_zone = pd.DataFrame(
        [
            [i + 1, ptid, z, ISOLF[z], pd.Timestamp("2005-01-01"), big, True]
            for i, (z, ptid, _s, _e) in enumerate(ZONES)
        ]
        + [[-1, -1, "Unknown", None, unknown_from, big, True]],
        columns=list(TABLES["DW.DIM_NYISO_ZONE"]),
    )
    z = db.zone.merge(dim_zone[["ZONE_SK", "ZONE_NAME"]], on="ZONE_NAME")
    z["UPDATED_UTC"] = ANCHOR + pd.Timedelta(minutes=50)
    z["ZONE"] = z["ZONE_NAME"]
    z["LOCAL_DATE"] = z["DATE"].dt.date
    z["LOCAL_HOUR"] = z["HOUR_KEY"]
    fact_zone = z[list(TABLES["DW.FACT_NYISO_ZONE_HOUR"])].reset_index(drop=True)

    nodes = db.node.drop_duplicates("PTID")[["PTID", "NODE_NAME", "LEVEL"]].reset_index(drop=True)
    nodes.insert(0, "NODE_SK", range(1, len(nodes) + 1))
    nodes["FIRST_SEEN_UTC"] = db.node["HOUR_START_UTC"].min()
    nodes["LAST_SEEN_UTC"] = db.node["HOUR_START_UTC"].max()
    nodes["VALID_FROM"], nodes["VALID_TO"], nodes["IS_CURRENT"] = (
        pd.Timestamp("2005-01-01"),
        big,
        True,
    )
    dim_node = nodes[list(TABLES["DW.DIM_PRICE_NODE"])]
    unknown_node = pd.DataFrame(
        [[-1, -1, "Unknown", None, None, None, unknown_from, big, True]], columns=dim_node.columns
    )
    dim_node = pd.concat([dim_node, unknown_node], ignore_index=True)
    np_ = db.node.merge(dim_node[["NODE_SK", "PTID"]], on="PTID")
    np_["UPDATED_UTC"] = ANCHOR + pd.Timedelta(minutes=50)
    np_["NAME"] = np_["NODE_NAME"]
    fact_node = np_[list(TABLES["DW.FACT_NODE_PRICE_HOUR"])]

    dates = pd.date_range(min(db.ba["DATE"]), max(db.ba["DATE"]) + pd.Timedelta(days=1))
    dim_date = pd.DataFrame(
        {
            "DATE_KEY": dates.strftime("%Y%m%d").astype(int),
            "DATE": dates.date,
            "YEAR": dates.year,
            "MONTH": dates.month,
            "DAY": dates.day,
            "DOW": dates.day_of_week + 1,  # ISO, as in models/snowflake/02_dims.sql
            "IS_WEEKEND": dates.day_of_week >= 5,
            "SEASON": [SEASON_OF_MONTH[m] for m in dates.month],
            "IS_US_HOLIDAY": False,
            "HOLIDAY_NAME": None,
        }
    )
    dim_hour = pd.DataFrame(
        {
            "HOUR_KEY": range(24),
            "HOUR_ENDING": range(1, 25),
            "IS_PEAK": [8 <= h + 1 <= 23 for h in range(24)],
            "DAYPART": [("night", "morning", "afternoon", "evening")[h // 6] for h in range(24)],
        }
    )
    dim_regime = pd.DataFrame(
        [[k, label, lo, hi] for k, label, lo, hi in TEMP_REGIMES],
        columns=list(TABLES["DW.DIM_TEMP_REGIME"]),
    )
    points = pd.DataFrame(
        [
            [1, "NYC", "New York city", "NY", 40.71, -74.01, "3651000"],
            [2, "BUF", "Buffalo city", "NY", 42.89, -78.88, "3611000"],
        ],
        columns=list(TABLES["DW.DIM_WEATHER_POINT"]),
    )
    nyis_sk = int(dim_ba.loc[dim_ba["BA_CODE"] == "NYIS", "BA_SK"].iloc[0])
    bridge = pd.DataFrame(
        [
            [
                nyis_sk,
                1,
                "NYIS",
                "NYC",
                8_478_072,
                0.92,
                2024,
                pd.Timestamp("2015-01-01"),
                big,
                True,
            ],
            [nyis_sk, 2, "NYIS", "BUF", 274_678, 0.08, 2024, pd.Timestamp("2015-01-01"), big, True],
        ],
        columns=list(TABLES["DW.BRIDGE_BA_WEATHER"]),
    )
    load_log = pd.DataFrame(
        [
            [
                "FACT_BA_HOUR",
                "demo-run-2",
                "part-00000.parquet",
                len(fact_ba),
                len(fact_ba),
                ANCHOR + pd.Timedelta(minutes=55),
            ]
        ],
        columns=list(TABLES["OPS.LOAD_LOG"]),
    )
    hist = db.ba[db.ba["ABS_PCT_ERROR"].notna() & ~db.ba["IS_OUTLIER"]]
    hist = hist.dropna(subset=["REGIME_KEY"])
    norms = []
    for keys, local_hour in (
        (["BA_CODE", "MONTH", "HOUR_KEY", "REGIME_KEY"], True),
        (["BA_CODE", "MONTH", "REGIME_KEY"], False),
    ):
        g = hist.groupby(keys)["ABS_PCT_ERROR"]
        n = pd.DataFrame(
            {
                "N_HOURS": g.size(),
                "P50_ABS_PCT_ERROR": g.median(),
                "P90_ABS_PCT_ERROR": g.quantile(0.9),
            }
        ).reset_index()
        n["LOCAL_HOUR"] = n["HOUR_KEY"] if local_hour else None
        norms.append(n)
    norm = pd.concat(norms, ignore_index=True)
    norm["WINDOW_START"] = hist["DATE"].min().date()
    norm["WINDOW_END"] = hist["DATE"].max().date()
    norm["UPDATED_UTC"] = ANCHOR + pd.Timedelta(minutes=50)
    norm["REGIME_KEY"] = norm["REGIME_KEY"].astype(int)
    quality = (
        db.ba.dropna(subset=["ERROR_MW"])
        .groupby("BA_CODE")
        .agg(N_HOURS=("ERROR_MW", "size"), E=("ERROR_MW", "sum"), D=("DEMAND_MW", "sum"))
    )
    quality["BIAS_PCT"] = quality["E"] / quality["D"]
    quality["DQ_SUSPECT"] = quality["BIAS_PCT"].abs() > 0.10
    quality["UPDATED_UTC"] = ANCHOR + pd.Timedelta(minutes=50)
    quality = quality.reset_index()
    return {
        "DW.DIM_BA": dim_ba,
        "DW.DIM_NYISO_ZONE": dim_zone,
        "DW.DIM_PRICE_NODE": dim_node,
        "DW.DIM_WEATHER_POINT": points,
        "DW.BRIDGE_BA_WEATHER": bridge,
        "DW.DIM_DATE": dim_date,
        "DW.DIM_HOUR": dim_hour,
        "DW.DIM_TEMP_REGIME": dim_regime,
        "DW.FACT_BA_HOUR": fact_ba,
        "DW.FACT_NYISO_ZONE_HOUR": fact_zone,
        "DW.FACT_NODE_PRICE_HOUR": fact_node,
        "DW.FACT_LIVE_ALERT": db.alerts[list(TABLES["DW.FACT_LIVE_ALERT"])],
        "DW.FACT_STREAM_BATCH": db.stream_batches,
        "DW.BA_ERROR_NORM": norm[list(TABLES["DW.BA_ERROR_NORM"])],
        "DW.BA_QUALITY": quality[list(TABLES["DW.BA_QUALITY"])],
        "OPS.LOAD_LOG": load_log,
        "OPS.RECONCILIATION": db.reconciliation,
    }


if __name__ == "__main__":  # quick look: python app/demo_data.py
    d = DemoDB()
    for name in queries.QUERIES:
        print(f"{name:28s} {d.query(name).shape}")
