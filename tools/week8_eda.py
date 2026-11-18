"""Week 8 check-in EDA on a slice of real data.

Inputs (downloaded into data/raw/, gitignored):
  data/raw/nyiso/2026{10,11}_{pal,isolf}.zip      NYISO monthly archives of daily CSVs
  data/raw/eia930/EIA930_BALANCE_*.csv            EIA-930 six-month bulk files

Outputs (aggregates only, safe to commit): docs/evidence/week8/*.csv + summary.json

The NYISO files are parsed with the *same* parser the live poller uses
(ingest.nyiso.parse), so this run also exercises stage-1 code on ~7 weeks of history,
including the DST-end day (Nov 1).

    python tools/week8_eda.py
"""

from __future__ import annotations

import json
import zipfile
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from ingest.nyiso import DATASETS, parse

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
OUT = ROOT / "docs" / "evidence" / "week8"
FETCHED = datetime(2026, 11, 18, 2, 0, tzinfo=UTC)  # nominal "as of" for look-ahead flags


# ---------------------------------------------------------------- NYISO
def load_nyiso(dataset: str) -> tuple[pd.DataFrame, list[dict]]:
    frames, reports = [], []
    for zpath in sorted((RAW / "nyiso").glob(f"2026*_{dataset}.zip")):
        with zipfile.ZipFile(zpath) as zf:
            for name in sorted(zf.namelist()):
                records, rep = parse(
                    DATASETS[dataset], zf.read(name), source_file=name, fetched_at=FETCHED
                )
                frames.append(pd.DataFrame.from_records(records))
                reports.append({"file": name, **{k: v for k, v in vars(rep).items()}})
    df = pd.concat(frames, ignore_index=True)
    df["ts_utc"] = pd.to_datetime(df["ts_utc"], utc=True)
    return df, reports


def nyiso_eda() -> dict:
    pal, pal_reports = load_nyiso("pal")
    isolf, isolf_reports = load_nyiso("isolf")

    # --- EDA on the 5-min actuals
    pal["file_date"] = pal["source_file"].str[:8]
    per_day = pal.groupby("file_date").agg(
        rows=("load_mw", "size"),
        timestamps=("ts_utc", "nunique"),
        nulls=("load_mw", lambda s: int(s.isna().sum())),
    )
    per_day.to_csv(OUT / "nyiso_pal_per_day.csv")
    dup_keys = int(pal.duplicated(["entity", "ts_utc"]).sum())
    off_grid = int(((pal["ts_utc"].dt.minute % 5 != 0) | (pal["ts_utc"].dt.second != 0)).sum())

    # --- Actual hourly load: mean of the on-grid 5-min readings in each hour-beginning (UTC).
    # pal also carries a few extra off-grid readings a day (e.g. 07:05:09): that is why a
    # normal day has ~292 timestamps, not 288. They would over-weight event minutes.
    pal["hour_utc"] = pal["ts_utc"].dt.floor("h")
    on_grid = (pal["ts_utc"].dt.minute % 5 == 0) & (pal["ts_utc"].dt.second == 0)
    actual = (
        pal[on_grid]
        .dropna(subset=["load_mw"])
        .groupby(["entity", "hour_utc"])
        .agg(actual_mw=("load_mw", "mean"), n_5min=("load_mw", "size"))
        .reset_index()
    )
    total = actual.groupby("hour_utc").agg(actual_mw=("actual_mw", "sum")).reset_index()
    total["entity"] = "NYISO"
    actual = pd.concat([actual, total], ignore_index=True)

    # --- Day-ahead forecast: file D (posted ~07:00 ET on D-1), rows whose ET date is D
    isolf["file_date"] = isolf["source_file"].str[:8]
    isolf["et_date"] = pd.to_datetime(isolf["ts_local"]).dt.strftime("%Y%m%d")
    da = isolf[isolf["et_date"] == isolf["file_date"]].copy()
    da["entity"] = da["entity"].str.upper()
    da = da.rename(columns={"ts_utc": "hour_utc", "load_forecast_mw": "forecast_mw"})
    da = da[["entity", "hour_utc", "forecast_mw"]]

    joined = actual.merge(da, on=["entity", "hour_utc"], how="inner")
    joined = joined[joined["actual_mw"] > 0]
    joined["err_mw"] = joined["forecast_mw"] - joined["actual_mw"]
    joined["ape"] = joined["err_mw"].abs() / joined["actual_mw"]
    joined["hour_et"] = joined["hour_utc"].dt.tz_convert("America/New_York").dt.hour

    by_zone = (
        joined.groupby("entity")
        .agg(
            hours=("ape", "size"),
            mape_pct=("ape", lambda s: 100 * s.mean()),
            p95_ape_pct=("ape", lambda s: 100 * s.quantile(0.95)),
            bias_pct=("err_mw", lambda s: 0.0),  # filled below
        )
        .reset_index()
    )
    bias = joined.groupby("entity").apply(
        lambda g: 100 * g["err_mw"].sum() / g["actual_mw"].sum(), include_groups=False
    )
    by_zone["bias_pct"] = by_zone["entity"].map(bias)
    by_zone = by_zone.sort_values("mape_pct", ascending=False)
    by_zone.round(2).to_csv(OUT / "nyiso_da_error_by_zone.csv", index=False)

    sys_ = joined[joined["entity"] == "NYISO"]
    by_hour = (
        sys_.groupby("hour_et")
        .agg(mape_pct=("ape", lambda s: 100 * s.mean()), hours=("ape", "size"))
        .reset_index()
    )
    by_hour.round(2).to_csv(OUT / "nyiso_da_error_by_hour.csv", index=False)
    daily = (
        sys_.assign(day=sys_["hour_utc"].dt.tz_convert("America/New_York").dt.date)
        .groupby("day")
        .agg(
            mape_pct=("ape", lambda s: 100 * s.mean()), max_ape_pct=("ape", lambda s: 100 * s.max())
        )
        .reset_index()
    )
    daily.round(2).to_csv(OUT / "nyiso_da_error_by_day.csv", index=False)
    worst = sys_.nlargest(5, "ape")[["hour_utc", "forecast_mw", "actual_mw", "ape"]]

    dst_day = per_day.loc["20261101"] if "20261101" in per_day.index else None
    return {
        "pal_files": len(pal_reports),
        "isolf_files": len(isolf_reports),
        "pal_rows": int(len(pal)),
        "pal_zones": int(pal["entity"].nunique()),
        "pal_null_values": int(pal["load_mw"].isna().sum()),
        "pal_duplicate_keys": dup_keys,
        "pal_off_5min_grid_rows": off_grid,
        "pal_bad_rows": int(sum(r["bad_rows"] for r in pal_reports)),
        "pal_timestamps_per_day": per_day["timestamps"].describe().round(1).to_dict(),
        "pal_dst_day_timestamps": None if dst_day is None else int(dst_day["timestamps"]),
        "isolf_rows": int(len(isolf)),
        "joined_zone_hours": int(len(joined)),
        "date_range_utc": [str(joined["hour_utc"].min()), str(joined["hour_utc"].max())],
        "system_mape_pct": round(100 * sys_["ape"].mean(), 2),
        "system_bias_pct": round(100 * sys_["err_mw"].sum() / sys_["actual_mw"].sum(), 2),
        "system_hours_over_5pct": int((sys_["ape"] > 0.05).sum()),
        "system_hours": int(len(sys_)),
        "worst_system_hours": [
            {
                "hour_utc": str(r.hour_utc),
                "forecast_mw": round(r.forecast_mw),
                "actual_mw": round(r.actual_mw),
                "ape_pct": round(100 * r.ape, 1),
            }
            for r in worst.itertuples()
        ],
        "_system_hourly": sys_[["hour_utc", "actual_mw", "forecast_mw"]],
    }


# ---------------------------------------------------------------- EIA-930
EIA_COLS = {
    "Balancing Authority": "ba",
    "UTC Time at End of Hour": "utc_end",
    "Demand Forecast (MW)": "df_mw",
    "Demand (MW)": "d_mw",
    "Demand (MW) (Imputed)": "d_imputed_mw",
}


def load_eia() -> pd.DataFrame:
    frames = []
    for path in sorted((RAW / "eia930").glob("EIA930_BALANCE_*.csv")):
        df = pd.read_csv(path, usecols=list(EIA_COLS), thousands=",", low_memory=False)
        frames.append(df.rename(columns=EIA_COLS).assign(source_file=path.name))
    df = pd.concat(frames, ignore_index=True)
    df["utc_end"] = pd.to_datetime(df["utc_end"], format="%m/%d/%Y %I:%M:%S %p", utc=True)
    for c in ("df_mw", "d_mw", "d_imputed_mw"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def season(month: int) -> str:
    return {12: "winter", 1: "winter", 2: "winter", 6: "summer", 7: "summer", 8: "summer"}.get(
        month, "shoulder"
    )


def eia_eda(nyiso_system: pd.DataFrame) -> dict:
    df = load_eia()
    rows = len(df)
    dup = int(df.duplicated(["ba", "utc_end"]).sum())

    per_ba = df.groupby("ba").agg(
        rows=("d_mw", "size"),
        demand_null_pct=("d_mw", lambda s: 100 * s.isna().mean()),
        forecast_null_pct=("df_mw", lambda s: 100 * s.isna().mean()),
    )
    reports_forecast = per_ba[per_ba["forecast_null_pct"] < 100].index

    v = df.dropna(subset=["d_mw", "df_mw"]).copy()
    v = v[v["ba"].isin(reports_forecast)]
    nonpos = int((v["d_mw"] <= 0).sum())
    v = v[v["d_mw"] > 0]
    v["ape"] = (v["df_mw"] - v["d_mw"]).abs() / v["d_mw"]
    # Outliers: forecast off by more than 50% of demand is almost always a reporting glitch
    # (unit errors, stuck values). Count them for EDA, exclude them from the error metric.
    outlier = v["ape"] > 0.5
    n_outliers = int(outlier.sum())
    v = v[~outlier]
    v["season"] = v["utc_end"].dt.month.map(season)

    ba_err = v.groupby("ba").agg(
        hours=("ape", "size"),
        mape_pct=("ape", lambda s: 100 * s.mean()),
        p95_ape_pct=("ape", lambda s: 100 * s.quantile(0.95)),
    )
    bias = v.groupby("ba").apply(
        lambda g: 100 * (g["df_mw"] - g["d_mw"]).sum() / g["d_mw"].sum(), include_groups=False
    )
    ba_err["bias_pct"] = bias
    # Data-quality rule: a persistent |bias| > 10% means forecast and demand describe
    # different footprints (FPC ~ -23% every month) or broken reporting (PSEI drifting to
    # -60%), not forecast skill. Flag these and keep them out of the Q1 ranking.
    ba_err["dq_suspect"] = ba_err["bias_pct"].abs() > 10
    ba_err = per_ba.join(ba_err, how="left").sort_values("mape_pct", ascending=False)
    ba_err.round(2).to_csv(OUT / "eia_da_error_by_ba.csv")

    seas = (
        v.groupby(["ba", "season"])["ape"].mean().mul(100).unstack().round(2)
        .dropna(subset=["winter", "summer"])
    )  # fmt: skip
    seas.to_csv(OUT / "eia_da_error_by_ba_season.csv")
    suspects = sorted(ba_err.index[ba_err["dq_suspect"].fillna(False).astype(bool)])
    big = ba_err[(ba_err["hours"] >= 5000) & ~ba_err.index.isin(suspects)]
    seas = seas[~seas.index.isin(suspects)]

    # --- Cross-source check: EIA's NYIS vs NYISO's own feeds, same hours
    nyis = df[df["ba"] == "NYIS"].copy()
    nyis["hour_utc"] = nyis["utc_end"] - pd.Timedelta(hours=1)  # hour-ending -> beginning
    x = nyiso_system.merge(nyis[["hour_utc", "d_mw", "df_mw"]], on="hour_utc", how="inner")
    x = x.dropna(subset=["d_mw", "df_mw"])
    x["actual_diff_pct"] = 100 * (x["d_mw"] - x["actual_mw"]) / x["actual_mw"]
    x["forecast_diff_pct"] = 100 * (x["df_mw"] - x["forecast_mw"]) / x["forecast_mw"]
    x.round(2).to_csv(OUT / "crosscheck_eia_nyis_vs_nyiso.csv", index=False)

    return {
        "eia_files": sorted(df["source_file"].unique().tolist()),
        "eia_rows": rows,
        "eia_bas": int(df["ba"].nunique()),
        "eia_bas_with_forecast": int(len(reports_forecast)),
        "eia_date_range_utc": [str(df["utc_end"].min()), str(df["utc_end"].max())],
        "eia_duplicate_keys": dup,
        "eia_demand_null_pct": round(100 * df["d_mw"].isna().mean(), 2),
        "eia_forecast_null_pct": round(100 * df["df_mw"].isna().mean(), 2),
        "eia_nonpositive_demand_rows": nonpos,
        "eia_outlier_rows_gt50pct": n_outliers,
        "eia_valid_pairs": int(len(v)),
        "eia_dq_suspect_bas": {b: round(float(ba_err.loc[b, "bias_pct"]), 1) for b in suspects},
        "eia_ranked_bas": int(len(big)),
        "eia_median_ba_mape_pct": round(float(big["mape_pct"].median()), 2),
        "eia_worst5": big["mape_pct"].head(5).round(2).to_dict(),
        "eia_best5": big["mape_pct"].tail(5).round(2).to_dict(),
        "eia_nyis_mape_pct": round(float(ba_err.loc["NYIS", "mape_pct"]), 2),
        "eia_season_median_mape_pct": seas.median().round(2).to_dict(),
        "eia_bas_worse_in_winter": int((seas["winter"] > seas["summer"]).sum()),
        "eia_bas_with_both_seasons": int(len(seas)),
        "crosscheck_hours": int(len(x)),
        "crosscheck_actual_diff_pct_median": round(float(x["actual_diff_pct"].median()), 2),
        "crosscheck_actual_absdiff_pct_p95": round(
            float(x["actual_diff_pct"].abs().quantile(0.95)), 2
        ),
        "crosscheck_forecast_absdiff_pct_median": round(
            float(x["forecast_diff_pct"].abs().median()), 2
        ),
    }


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    ny = nyiso_eda()
    system = ny.pop("_system_hourly")
    eia = eia_eda(system)
    summary = {"generated_at_utc": datetime.now(UTC).isoformat(timespec="seconds"), **ny, **eia}
    (OUT / "summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(json.dumps(summary, indent=2, default=str))


if __name__ == "__main__":
    main()
