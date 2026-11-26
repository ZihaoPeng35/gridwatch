"""Check the Q1-Q4 numbers by recomputing them on a second engine.

    python tools/check_numbers.py                    # frozen window ends 5 days ago
    python tools/check_numbers.py --end-date 2026-11-20 --no-write

Every headline number the app shows comes from a SQL file in app/sql/ run on the Snowflake star
(GRIDWATCH.DW). This script runs those same files through the app's own bind plumbing
(app/queries.py) and, next to each, an independent Spark SQL query written straight against
Databricks Gold (workspace.gridwatch_gold), which is the source the warehouse was loaded from.
The two queries share no code: the Spark side has no dimensions, no surrogate keys and no
DIM_DATE, only Gold's own columns. Matching results therefore check the star joins (DIM_DATE
local dates and seasons, SCD2 labels, the norm lookup) as well as the load.

Why a frozen window: the live job rewrites the last 72 h of Gold every 15 minutes and Snowflake
loads it hourly, so the two engines only agree exactly on hours neither will touch again. Q1-Q3
stop at --end-date (default: today minus 5 days). Q4 live alerts are compared below the window
start of the newest run Snowflake has merged; newer alert hours are reported as in flight.

Tolerances: floats agree to 1e-9 relative (two engines sum in different orders). Snowflake
divides integers to 6 decimal places, so shares and rates of counts get 1e-6 absolute.
Output: docs/evidence/numbers/numbers_check_{UTC date}.json and .csv. Exit 1 on any failure.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = ROOT / "docs" / "evidence" / "numbers"
GOLD = "workspace.gridwatch_gold"
REL_TOL = 1e-9
ABS_TOL = 1e-12
INT_RATIO_TOL = 1e-6  # Snowflake NUMBER / NUMBER keeps 6 decimals


@dataclass
class Check:
    name: str
    question: str
    query: str  # app/sql query name (queries.QUERIES)
    params: dict
    keys: list[str]
    gold_sql: str
    coarse: set[str] = field(default_factory=set)  # columns compared at INT_RATIO_TOL
    headline: str = ""  # how to print the top rows


# Spark SQL on Gold. Filters mirror the contract the app SQL documents: APE not null, no
# outliers (APE > 0.5), no dq_suspect BAs; local dates from Gold's own local_date.
_BA_FILTER = """abs_pct_error IS NOT NULL AND NOT coalesce(is_outlier, false)
      AND NOT coalesce(dq_suspect, false)"""
_BINS = """CASE WHEN t < 1 THEN 1 WHEN t < 2 THEN 2 WHEN t < 4 THEN 3 WHEN t < 6 THEN 4
            WHEN t < 10 THEN 5 ELSE 6 END"""


def build_checks(start: str, weather_start: str, end: str) -> list[Check]:
    win = f"local_date BETWEEN DATE'{start}' AND DATE'{end}'"
    wwin = f"local_date BETWEEN DATE'{weather_start}' AND DATE'{end}'"
    full = {"start_date": start, "end_date": end}
    weather = {"start_date": weather_start, "end_date": end}
    return [
        Check(
            "q1_ba_ranking",
            "Q1 which BAs miss most (median / p90 APE, bias)",
            "q1_ba_ranking",
            full,
            ["BA_CODE"],
            f"""
SELECT ba_code AS BA_CODE, count(*) AS N_HOURS,
       percentile(abs_pct_error, 0.5) AS MEDIAN_APE, percentile(abs_pct_error, 0.9) AS P90_APE,
       avg(abs_pct_error) AS MAPE, sum(error_mw) / nullif(sum(demand_mw), 0) AS BIAS_PCT
FROM {GOLD}.ba_hour
WHERE {win} AND {_BA_FILTER}
GROUP BY ba_code HAVING count(*) >= 500""",
            headline="MEDIAN_APE",
        ),
        Check(
            "q1_by_regime",
            "Q1 error by temperature regime x season",
            "q1_by_regime",
            full,
            ["REGIME_KEY", "SEASON"],
            f"""
WITH cells AS (
  SELECT regime_key AS REGIME_KEY, lower(season) AS SEASON, count(*) AS N_HOURS,
         percentile(abs_pct_error, 0.5) AS MEDIAN_APE, percentile(abs_pct_error, 0.9) AS P90_APE
  FROM {GOLD}.ba_hour
  WHERE {win} AND {_BA_FILTER} AND regime_key IS NOT NULL
  GROUP BY regime_key, lower(season))
SELECT *, N_HOURS / sum(N_HOURS) OVER (PARTITION BY SEASON) AS SHARE_OF_HOURS FROM cells""",
            coarse={"SHARE_OF_HOURS"},
        ),
        Check(
            "q1_ny_zones",
            "Q1 NYISO zones vs the NYISO system (EIA x NYISO)",
            "q1_ny_zones",
            full,
            ["ZONE_NAME"],
            f"""
WITH sys AS (
  SELECT hour_start_utc, abs_pct_error AS sys_ape FROM {GOLD}.ba_hour
  WHERE ba_code = 'NYIS' AND abs_pct_error IS NOT NULL AND NOT coalesce(is_outlier, false)),
zone_all AS (
  SELECT * FROM {GOLD}.nyiso_zone_hour WHERE {win} AND zone <> 'NYISO'),
zone_sum AS (
  SELECT hour_start_utc,
         abs(sum(da_forecast_mw) - sum(actual_mw)) / nullif(sum(actual_mw), 0) AS zsum_ape
  FROM zone_all WHERE actual_mw IS NOT NULL AND da_forecast_mw IS NOT NULL
  GROUP BY hour_start_utc
  HAVING count(*) = (SELECT count(DISTINCT zone) FROM zone_all)),
joined AS (
  SELECT z.zone, z.actual_mw, z.error_mw, z.abs_pct_error, s.sys_ape, zs.zsum_ape
  FROM zone_all z JOIN sys s ON s.hour_start_utc = z.hour_start_utc
  LEFT JOIN zone_sum zs ON zs.hour_start_utc = z.hour_start_utc
  WHERE z.abs_pct_error IS NOT NULL AND z.abs_pct_error <= 0.5)
SELECT zone AS ZONE_NAME, count(*) AS N_HOURS, avg(abs_pct_error) AS MAPE,
       percentile(abs_pct_error, 0.5) AS MEDIAN_APE, percentile(abs_pct_error, 0.9) AS P90_APE,
       sum(error_mw) / nullif(sum(actual_mw), 0) AS BIAS_PCT,
       avg(sys_ape) AS SYSTEM_MAPE_EIA, avg(zsum_ape) AS SYSTEM_MAPE_ZONESUM,
       avg(abs_pct_error) / nullif(avg(sys_ape), 0) AS RATIO_TO_SYSTEM
FROM joined GROUP BY zone""",
            headline="MAPE",
        ),
        Check(
            "q2_temp_bins",
            "Q2 load miss by size of the temperature-forecast miss",
            "q2_temp_bins",
            weather,
            ["BIN_KEY"],
            f"""
WITH base AS (
  SELECT abs(temp_forecast_f - temp_era5_f) AS t, abs_pct_error FROM {GOLD}.ba_hour
  WHERE {wwin} AND {_BA_FILTER}
    AND temp_forecast_f IS NOT NULL AND temp_era5_f IS NOT NULL),
bins AS (
  SELECT {_BINS} AS BIN_KEY, count(*) AS N_HOURS, avg(t) AS MEAN_ABS_TEMP_ERR_F,
         avg(abs_pct_error) AS MEAN_APE, percentile(abs_pct_error, 0.5) AS MEDIAN_APE,
         percentile(abs_pct_error, 0.9) AS P90_APE
  FROM base GROUP BY 1)
SELECT *, N_HOURS / sum(N_HOURS) OVER () AS SHARE_OF_HOURS,
       MEAN_APE / first_value(MEAN_APE) OVER (ORDER BY BIN_KEY) AS LIFT_VS_FIRST_BIN
FROM bins""",
            coarse={"SHARE_OF_HOURS"},
            headline="MEAN_APE",
        ),
        Check(
            "q2_ba_regression",
            "Q2 per-BA regression of load miss on temperature miss",
            "q2_ba_regression",
            weather,
            ["BA_CODE"],
            f"""
WITH base AS (
  SELECT ba_code, abs_pct_error, error_mw / nullif(demand_mw, 0) AS signed_pct,
         temp_forecast_f - temp_era5_f AS te
  FROM {GOLD}.ba_hour
  WHERE {wwin} AND {_BA_FILTER}
    AND temp_forecast_f IS NOT NULL AND temp_era5_f IS NOT NULL)
SELECT ba_code AS BA_CODE, count(*) AS N_HOURS, avg(abs(te)) AS MEAN_ABS_TEMP_ERR_F,
       avg(abs_pct_error) AS MAPE,
       regr_slope(abs_pct_error, abs(te)) AS SLOPE_ABS_PER_F,
       regr_r2(abs_pct_error, abs(te)) AS R2_ABS, corr(abs_pct_error, abs(te)) AS CORR_ABS,
       regr_slope(signed_pct, te) AS SLOPE_SIGNED_PER_F, regr_r2(signed_pct, te) AS R2_SIGNED,
       corr(signed_pct, te) AS CORR_SIGNED
FROM base GROUP BY ba_code HAVING count(*) >= 500""",
            headline="R2_ABS",
        ),
        Check(
            "q2_miss_hours",
            "Q2 do miss hours (above the p90 norm) carry bigger temperature errors?",
            "q2_miss_hours",
            weather | {"big_temp_err_f": 4.0},
            ["BA_CODE"],
            f"""
WITH ev AS (
  SELECT h.ba_code, h.abs_pct_error, abs(h.temp_forecast_f - h.temp_era5_f) AS t,
         coalesce(IF(nf.n_hours >= 20, nf.p90_abs_pct_error, NULL), nc.p90_abs_pct_error) AS p90
  FROM {GOLD}.ba_hour h
  LEFT JOIN {GOLD}.ba_error_norm nf
    ON nf.ba_code = h.ba_code AND nf.month = month(h.local_date)
   AND nf.local_hour = h.local_hour AND nf.regime_key = h.regime_key
  LEFT JOIN {GOLD}.ba_error_norm nc
    ON nc.ba_code = h.ba_code AND nc.month = month(h.local_date)
   AND nc.local_hour IS NULL AND nc.regime_key = h.regime_key
  WHERE {wwin.replace("local_date", "h.local_date")}
    AND h.abs_pct_error IS NOT NULL AND NOT coalesce(h.is_outlier, false)
    AND NOT coalesce(h.dq_suspect, false)
    AND h.temp_forecast_f IS NOT NULL AND h.temp_era5_f IS NOT NULL),
fl AS (
  SELECT ba_code, t, IF(abs_pct_error > p90, 1, 0) AS m, IF(t >= 4.0, 1, 0) AS big
  FROM ev WHERE p90 IS NOT NULL)
SELECT ba_code AS BA_CODE, count(*) AS N_HOURS, sum(m) AS N_MISS,
       sum(m) / count(*) AS MISS_RATE,
       avg(IF(m = 1, t, NULL)) AS MEAN_ABS_TEMP_ERR_MISS,
       avg(IF(m = 0, t, NULL)) AS MEAN_ABS_TEMP_ERR_NORMAL,
       avg(IF(m = 1, t, NULL)) / nullif(avg(IF(m = 0, t, NULL)), 0) AS TEMP_ERR_LIFT,
       avg(IF(m = 1, big, NULL)) AS SHARE_BIG_TEMP_ERR_MISS,
       avg(IF(m = 0, big, NULL)) AS SHARE_BIG_TEMP_ERR_NORMAL
FROM fl GROUP BY ba_code HAVING count(*) >= 500""",
            coarse={"MISS_RATE", "SHARE_BIG_TEMP_ERR_MISS", "SHARE_BIG_TEMP_ERR_NORMAL"},
            headline="TEMP_ERR_LIFT",
        ),
        Check(
            "q3_zone_cost",
            "Q3 DA vs RT price gap and cost proxy in miss hours, by NYISO zone",
            "q3_zone_cost",
            full,
            ["ZONE_NAME"],
            f"""
WITH base AS (
  SELECT zone, error_mw, abs_pct_error, rt_minus_da,
         percentile(abs_pct_error, 0.9) OVER (PARTITION BY zone) AS p90
  FROM {GOLD}.nyiso_zone_hour
  WHERE {win} AND zone <> 'NYISO' AND abs_pct_error IS NOT NULL AND abs_pct_error <= 0.5
    AND rt_minus_da IS NOT NULL),
fl AS (
  SELECT zone, p90, error_mw, rt_minus_da, abs(error_mw) * abs(rt_minus_da) AS cost,
         IF(abs_pct_error > p90, 1, 0) AS m FROM base)
SELECT zone AS ZONE_NAME, max(p90) AS MISS_THRESHOLD_APE, sum(m) AS N_MISS_HOURS,
       sum(1 - m) AS N_NORMAL_HOURS,
       avg(IF(m = 1, rt_minus_da, NULL)) AS AVG_GAP_MISS,
       avg(IF(m = 0, rt_minus_da, NULL)) AS AVG_GAP_NORMAL,
       avg(IF(m = 1, abs(rt_minus_da), NULL)) AS AVG_ABS_GAP_MISS,
       avg(IF(m = 0, abs(rt_minus_da), NULL)) AS AVG_ABS_GAP_NORMAL,
       avg(IF(m = 1 AND error_mw < 0, rt_minus_da, NULL)) AS AVG_GAP_UNDER_MISS,
       avg(IF(m = 1 AND error_mw > 0, rt_minus_da, NULL)) AS AVG_GAP_OVER_MISS,
       sum(IF(m = 1, cost, 0)) AS COST_USD_MISS, sum(IF(m = 0, cost, 0)) AS COST_USD_NORMAL,
       sum(IF(m = 1, cost, 0)) / nullif(sum(m), 0) AS COST_PER_MISS_HOUR,
       sum(IF(m = 0, cost, 0)) / nullif(sum(1 - m), 0) AS COST_PER_NORMAL_HOUR
FROM fl GROUP BY zone""",
            headline="COST_PER_MISS_HOUR",
        ),
    ]


# --------------------------------------------------------------------------- engines


def run_gold(sql: str, profile: str) -> pd.DataFrame:
    sys.path.insert(0, str(ROOT / "tools"))
    from dbsql import run_sql

    cols, rows = run_sql(sql, profile)
    df = pd.DataFrame(rows, columns=[c.upper() for c in cols])
    return _numeric(df)


def run_snowflake(conn, query: str, params: dict) -> pd.DataFrame:
    import queries

    p = queries.params_for(query, params)
    cur = conn.cursor()
    cur.execute(queries.to_pyformat(queries.sql_text(query)), p)
    df = pd.DataFrame(cur.fetchall(), columns=[d[0].upper() for d in cur.description])
    return _numeric(df)


def _numeric(df: pd.DataFrame) -> pd.DataFrame:
    for c in df.columns:
        if df[c].dtype == object:
            conv = pd.to_numeric(df[c], errors="coerce")
            if conv.notna().sum() == df[c].notna().sum():  # every non-null value is a number
                df[c] = conv.astype(float)
    return df


# --------------------------------------------------------------------------- compare


def _key(df: pd.DataFrame, keys: list[str]) -> pd.Series:
    return df[keys].astype(str).agg("|".join, axis=1).str.replace(r"\.0\b", "", regex=True)


def compare(check: Check, sf: pd.DataFrame, gold: pd.DataFrame) -> list[dict]:
    """One record per compared column, plus one for the key sets."""
    sf, gold = sf.copy(), gold.copy()
    sf["_K"], gold["_K"] = _key(sf, check.keys), _key(gold, check.keys)
    only_sf = sorted(set(sf["_K"]) - set(gold["_K"]))
    only_gold = sorted(set(gold["_K"]) - set(sf["_K"]))
    out = [
        {
            "CHECK": check.name,
            "COLUMN": "(keys)",
            "SNOWFLAKE": len(sf),
            "GOLD": len(gold),
            "MAX_ABS_DIFF": len(only_sf) + len(only_gold),
            "MAX_REL_DIFF": None,
            "PASSED": not only_sf and not only_gold and sf["_K"].is_unique,
            "DETAIL": f"only Snowflake {only_sf[:5]}, only Gold {only_gold[:5]}"
            if only_sf or only_gold
            else f"{len(sf)} keys match",
        }
    ]
    m = sf.merge(gold, on="_K", suffixes=("_SF", "_GOLD"))
    for col in [c for c in gold.columns if c not in check.keys and c != "_K"]:
        if f"{col}_SF" not in m:
            out.append(_missing(check, col))
            continue
        a, b = m[f"{col}_SF"].astype(float), m[f"{col}_GOLD"].astype(float)
        both_null = a.isna() & b.isna()
        one_null = a.isna() ^ b.isna()
        valid = ~both_null & ~one_null
        diff = (a[valid] - b[valid]).abs()
        rel = (diff / b[valid].abs()).fillna(0)  # x/0 = inf (fails unless within tol_abs); 0/0 -> 0
        tol_abs = INT_RATIO_TOL if col in check.coarse else ABS_TOL
        tol_label = "1e-6 abs" if col in check.coarse else "1e-9 rel"
        ok_each = (diff <= tol_abs) | (rel <= REL_TOL)
        out.append(
            {
                "CHECK": check.name,
                "COLUMN": col,
                "SNOWFLAKE": float(a.sum(skipna=True)),
                "GOLD": float(b.sum(skipna=True)),
                "MAX_ABS_DIFF": float(diff.max()) if len(diff) else 0.0,
                "MAX_REL_DIFF": float(rel.max()) if len(rel) else 0.0,
                "PASSED": bool(ok_each.all()) and not one_null.any(),
                "DETAIL": f"{int(one_null.sum())} rows null on one side only"
                if one_null.any()
                else f"{len(diff)} rows, tolerance {tol_label}",
            }
        )
    return out


def _missing(check: Check, col: str) -> dict:
    return {
        "CHECK": check.name,
        "COLUMN": col,
        "SNOWFLAKE": None,
        "GOLD": None,
        "MAX_ABS_DIFF": None,
        "MAX_REL_DIFF": None,
        "PASSED": False,
        "DETAIL": "column missing in the Snowflake result",
    }


# --------------------------------------------------------------------------- Q4 alerts

SF_ALERTS = """SELECT ENTITY_TYPE, ENTITY, HOUR_START_UTC, ABS_PCT_ERROR, NORM_P90, RATIO
FROM GRIDWATCH.DW.FACT_LIVE_ALERT"""
GOLD_ALERTS = f"""SELECT entity_type, entity, date_format(hour_start_utc, 'yyyy-MM-dd HH:mm:ss')
  AS hour_start_utc, abs_pct_error, norm_p90, ratio FROM {GOLD}.live_alerts"""
# Lowest alert hour of the newest live_alerts run Snowflake has merged. Hours below it are final
# on both sides: every later run's 48 h window starts later.
SF_ALERT_CUTOFF = """SELECT m.RUN_ID, TO_TIMESTAMP_NTZ(m.MIN_KEY::STRING)
FROM GRIDWATCH.OPS.EXPORT_MANIFEST m
WHERE m.TABLE_NAME = 'live_alerts' AND EXISTS (SELECT 1 FROM GRIDWATCH.OPS.LOAD_LOG l
  WHERE l.TABLE_NAME = m.TABLE_NAME AND l.RUN_ID = m.RUN_ID AND l.STATUS = 'MERGED')
ORDER BY m.RUN_ID DESC LIMIT 1"""
ALERT_KEYS = ["ENTITY_TYPE", "ENTITY", "HOUR_START_UTC"]


def tier_counts(df: pd.DataFrame, alert_ratio: float) -> dict:
    alert = df["RATIO"].astype(float) >= alert_ratio
    return {
        "alert": int(alert.sum()),
        "elevated": int((~alert).sum()),
        "by_entity_type": {
            str(k): {"alert": int(a.sum()), "elevated": int((~a).sum())}
            for k, a in alert.groupby(df["ENTITY_TYPE"])
        },
    }


def check_alerts(conn, profile: str, alert_ratio: float) -> tuple[list[dict], dict]:
    cur = conn.cursor()
    cur.execute(SF_ALERT_CUTOFF)
    run_id, cutoff = cur.fetchone()
    cur.execute(SF_ALERTS)
    sf = pd.DataFrame(cur.fetchall(), columns=[d[0].upper() for d in cur.description])
    gold = run_gold(GOLD_ALERTS, profile)
    for df in (sf, gold):
        df["HOUR_START_UTC"] = pd.to_datetime(df["HOUR_START_UTC"])
    cutoff = pd.Timestamp(cutoff)
    sf_old = sf[sf["HOUR_START_UTC"] < cutoff]
    gold_old = gold[gold["HOUR_START_UTC"] < cutoff]
    check = Check("q4_alerts_final", "Q4 live alerts on final hours", "", {}, ALERT_KEYS, "")
    records = compare(check, _numeric(sf_old.copy()), _numeric(gold_old.copy()))
    tiers = {
        "snowflake": tier_counts(sf_old, alert_ratio),
        "gold": tier_counts(gold_old, alert_ratio),
    }
    t_sf, t_gold = tiers["snowflake"], tiers["gold"]
    records.append(
        {
            "CHECK": check.name,
            "COLUMN": f"tiers (alert >= {alert_ratio}x norm)",
            "SNOWFLAKE": t_sf["alert"],
            "GOLD": t_gold["alert"],
            "MAX_ABS_DIFF": abs(t_sf["alert"] - t_gold["alert"])
            + abs(t_sf["elevated"] - t_gold["elevated"]),
            "MAX_REL_DIFF": None,
            "PASSED": t_sf == t_gold,
            "DETAIL": f"alert/elevated Snowflake {t_sf['alert']}/{t_sf['elevated']}, "
            f"Gold {t_gold['alert']}/{t_gold['elevated']}",
        }
    )
    info = {
        "cutoff_run_id": run_id,
        "cutoff_hour_utc": str(cutoff),
        "final_hours": {
            "first": str(sf_old["HOUR_START_UTC"].min()),
            "last": str(sf_old["HOUR_START_UTC"].max()),
        },
        "tiers_final_hours": tiers,
        "in_flight": {
            "snowflake": int((sf["HOUR_START_UTC"] >= cutoff).sum()),
            "gold": int((gold["HOUR_START_UTC"] >= cutoff).sum()),
        },
    }
    return records, info


# --------------------------------------------------------------------------- main


def headline_rows(check: Check, sf: pd.DataFrame, n: int = 5) -> list[dict]:
    if not check.headline or check.headline not in sf:
        return sf.head(n).to_dict("records")
    keep = [*check.keys, *(["N_HOURS"] if "N_HOURS" in sf else []), check.headline]
    top = sf.sort_values(check.headline, ascending=False).head(n)[keep]
    return [
        {k: (None if isinstance(v, float) and math.isnan(v) else v) for k, v in r.items()}
        for r in top.to_dict("records")
    ]


def _line(name: str, bad: list[dict], text: str) -> str:
    note = f"  failed: {[r['COLUMN'] for r in bad]}" if bad else ""
    return f"{'FAIL' if bad else 'PASS'}  {name:18} {text}{note}"


def write_evidence(out_dir: Path, summary: dict, records: list[dict]) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = out_dir / f"numbers_check_{summary['generated_utc'][:10].replace('-', '')}"
    text = json.dumps(summary, indent=2, default=str) + "\n"
    stem.with_suffix(".json").write_text(text, encoding="utf-8")
    with stem.with_suffix(".csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(records[0]))
        w.writeheader()
        w.writerows(records)
    return stem


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Recompute Q1-Q4 on Databricks Gold and compare.")
    p.add_argument("--end-date", help="last local date of the frozen window (default today-5d)")
    p.add_argument("--connection", default="gridwatch_ro", help="~/.snowflake connection name")
    p.add_argument("--profile", default="a7", help="Databricks CLI profile")
    p.add_argument("--only", help="comma-separated check names")
    p.add_argument("--out-dir", default=str(OUT_DIR))
    p.add_argument("--no-write", action="store_true")
    args = p.parse_args(argv)

    sys.path.insert(0, str(ROOT / "app"))
    sys.path.insert(0, str(ROOT / "models" / "snowflake"))
    import queries
    from connect import connect

    end = args.end_date or (datetime.now(UTC).date() - timedelta(days=5)).isoformat()
    date.fromisoformat(end)
    checks = build_checks(queries.FULL_START, queries.WEATHER_START, end)
    only = set(args.only.split(",")) if args.only else None
    records: list[dict] = []
    headlines: dict[str, list[dict]] = {}
    alerts_info = None
    conn = connect(args.connection)
    try:
        for check in checks:
            if only and check.name not in only:
                continue
            sf = run_snowflake(conn, check.query, check.params)
            recs = compare(check, sf, run_gold(check.gold_sql, args.profile))
            records += recs
            headlines[check.name] = headline_rows(check, sf)
            bad = [r for r in recs if not r["PASSED"]]
            print(_line(check.name, bad, f"{len(sf):>4} rows, {len(recs) - 1} columns"))
        if not only or "q4_alerts_final" in only:
            recs, alerts_info = check_alerts(conn, args.profile, queries.ALERT_RATIO)
            records += recs
            bad = [r for r in recs if not r["PASSED"]]
            below = alerts_info["cutoff_hour_utc"]
            print(_line("q4_alerts_final", bad, f"{recs[0]['SNOWFLAKE']} flagged hours < {below}"))
    finally:
        conn.close()

    failed = [r for r in records if not r["PASSED"]]
    passed = len(records) - len(failed)
    print(f"\n{len(records)} comparisons, {passed} passed, {len(failed)} failed")
    for r in failed:
        print(f"  FAIL {r['CHECK']}.{r['COLUMN']}: {r['DETAIL']} (max abs {r['MAX_ABS_DIFF']})")
    if not args.no_write:
        summary = {
            "generated_utc": datetime.now(UTC).isoformat(timespec="seconds"),
            "window": {"start": queries.FULL_START, "weather_start": queries.WEATHER_START,
                       "end": end},
            "engines": {
                "snowflake": "app/sql/*.sql on GRIDWATCH.DW (role GRIDWATCH_RO)",
                "gold": f"independent Spark SQL on {GOLD} (tools/check_numbers.py)",
            },
            "tolerance": {"rel": REL_TOL, "abs_int_ratio": INT_RATIO_TOL},
            "comparisons": len(records),
            "failed": len(failed),
            "q4": alerts_info,
            "headlines_snowflake": headlines,
            "results": records,
        }  # fmt: skip
        stem = write_evidence(Path(args.out_dir), summary, records)
        print(f"wrote {stem}.json, .csv")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
