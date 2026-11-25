"""At-scale EDA of Silver/Gold on Databricks -> exports/eda/{run_id}/eda.json (+ CSVs).

The rubric asks for shape, distributions, missing values, outliers and surprises. Every number
here is computed with Spark over the full tables (no sampling), one SQL statement per item, so
each can be re-run and checked on its own (`queries()` is also parsed by the unit tests).

A failing query does not stop the profile: its error is recorded under `errors` and the rest
still lands, because an EDA file with one gap is more useful than none.
"""

from __future__ import annotations

import csv
import io
import json
import math
import os
import time
from datetime import UTC, datetime
from decimal import Decimal

from ingest.eia import REGIONS
from lake import contracts as c
from lake import gold

QUANTILES = (0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.99)
_Q = "array(" + ", ".join(str(q) for q in QUANTILES) + ")"
PRICE_SPIKE = 1000.0
_REGIONS = ", ".join(f"'{r}'" for r in sorted(REGIONS))


def _year_col(spec: c.TableSpec) -> str | None:
    typ = dict(spec.keys + spec.values + spec.extra).get(spec.event_col)
    return (
        spec.event_col if typ in ("TIMESTAMP", "DATE") and spec.event_col != "updated_utc" else None
    )


def shape_sql(catalog: str = c.CATALOG, prefix: str = c.SCHEMA_PREFIX) -> str:
    parts = []
    for spec in (*c.SILVER.values(), *c.GOLD.values()):
        ycol = _year_col(spec)
        year = f"year({ycol})" if ycol else "CAST(NULL AS INT)"
        parts.append(
            f"SELECT '{spec.layer}.{spec.name}' AS table_name, {year} AS year, count(*) AS n_rows "
            f"FROM {spec.fqn(catalog, prefix)} GROUP BY {year}"
        )
    return "\nUNION ALL\n".join(parts)


def null_share_sql(
    spec: c.TableSpec, catalog: str = c.CATALOG, prefix: str = c.SCHEMA_PREFIX
) -> str:
    ycol = _year_col(spec)
    year = f"year({ycol})" if ycol else "CAST(NULL AS INT)"
    cols = ", ".join(
        f"avg(CASE WHEN {v} IS NULL THEN 1.0 ELSE 0.0 END) AS null_{v}" for v in spec.value_names
    )
    return (
        f"SELECT '{spec.name}' AS table_name, {year} AS year, count(*) AS n_rows, {cols} "
        f"FROM {spec.fqn(catalog, prefix)} GROUP BY {year} ORDER BY year"
    )


def queries(catalog: str = c.CATALOG, prefix: str = c.SCHEMA_PREFIX) -> dict[str, tuple[str, str]]:
    """{name: (section, SQL)}."""
    n = gold.Names(catalog, prefix)
    bronze = c.schema("bronze", catalog, prefix)
    ops = c.schema("ops", catalog, prefix)
    lbmp, dam, eia = n.s("nyiso_lbmp_5min"), n.s("nyiso_dam_lbmp_hour"), n.s("eia_ba_hour")
    q: dict[str, tuple[str, str]] = {"rows_per_table_year": ("shape", shape_sql(catalog, prefix))}
    q["ba_coverage"] = (
        "shape",
        f"""SELECT count(DISTINCT ba_code) AS n_bas,
       count(DISTINCT CASE WHEN forecast_mw IS NOT NULL THEN ba_code END) AS n_bas_with_forecast,
       min(hour_end_utc) AS first_hour, max(hour_end_utc) AS last_hour,
       count_if(source = 'bulk') AS rows_bulk, count_if(source = 'api') AS rows_api
FROM {eia} WHERE NOT coalesce(is_region, false)""",
    )

    # ---- distributions
    q["abs_pct_error_overall"] = (
        "distributions",
        f"""SELECT count(abs_pct_error) AS n_hours,
       avg(abs_pct_error) AS mean, percentile_approx(abs_pct_error, {_Q}) AS quantiles,
       avg(error_mw / demand_mw) AS mean_signed_pct
FROM {n.g("ba_hour")} WHERE abs_pct_error IS NOT NULL AND NOT is_outlier""",
    )
    q["abs_pct_error_by_ba"] = (
        "distributions",
        f"""SELECT ba_code, count(abs_pct_error) AS n_hours,
       avg(CASE WHEN NOT is_outlier THEN abs_pct_error END) AS mean_ex_outliers,
       percentile_approx(abs_pct_error, {_Q}) AS quantiles,
       avg(CASE WHEN is_outlier THEN 1.0 ELSE 0.0 END) AS outlier_share,
       max(CAST(dq_suspect AS INT)) = 1 AS dq_suspect
FROM {n.g("ba_hour")} WHERE abs_pct_error IS NOT NULL
GROUP BY ba_code ORDER BY percentile_approx(abs_pct_error, 0.5) DESC""",
    )
    q["abs_pct_error_by_season_hour"] = (
        "distributions",
        f"""SELECT season, local_hour,
       count(*) AS n_hours, percentile_approx(abs_pct_error, 0.5) AS p50,
       percentile_approx(abs_pct_error, 0.9) AS p90
FROM {n.g("ba_hour")} WHERE abs_pct_error IS NOT NULL AND NOT is_outlier
GROUP BY season, local_hour ORDER BY season, local_hour""",
    )
    q["nyiso_zone_error"] = (
        "distributions",
        f"""SELECT zone, count(abs_pct_error) AS n_hours,
       percentile_approx(abs_pct_error, {_Q}) AS quantiles, avg(error_mw) AS mean_error_mw,
       avg(rt_minus_da) AS mean_rt_minus_da
FROM {n.g("nyiso_zone_hour")} GROUP BY zone ORDER BY zone""",
    )
    q["nyiso_load_by_zone"] = (
        "distributions",
        f"""SELECT zone, count(*) AS n,
       percentile_approx(load_mw, {_Q}) AS quantiles, min(load_mw) AS min, max(load_mw) AS max
FROM {n.s("nyiso_load_5min")} GROUP BY zone ORDER BY zone""",
    )
    q["eia_demand"] = (
        "distributions",
        f"""SELECT count(demand_mw) AS n,
       percentile_approx(demand_mw, {_Q}) AS quantiles, max(demand_mw) AS max
FROM {eia} WHERE NOT coalesce(is_region, false)""",
    )
    q["rt_price_by_level"] = (
        "distributions",
        f"""SELECT level, count(*) AS n,
       percentile_approx(lbmp_usd_mwh, {_Q}) AS quantiles, min(lbmp_usd_mwh) AS min,
       max(lbmp_usd_mwh) AS max, count(DISTINCT ptid) AS n_nodes
FROM {lbmp} WHERE NOT coalesce(is_lookahead, false) GROUP BY level""",
    )
    q["da_price"] = (
        "distributions",
        f"""SELECT count(*) AS n,
       percentile_approx(lbmp_usd_mwh, {_Q}) AS quantiles, min(lbmp_usd_mwh) AS min,
       max(lbmp_usd_mwh) AS max
FROM {dam}""",
    )

    # ---- missing values
    for spec in c.SILVER.values():
        q[f"null_share_{spec.name}"] = ("missing", null_share_sql(spec, catalog, prefix))
    q["eia_blank_cells"] = (
        "missing",
        f"""SELECT substr(data_date, 7, 4) AS year, count(*) AS n_rows,
       avg(CASE WHEN coalesce(trim(demand), '') = '' THEN 1.0 ELSE 0.0 END) AS blank_demand,
       avg(CASE WHEN coalesce(trim(demand_forecast), '') = '' THEN 1.0 ELSE 0.0 END)
         AS blank_forecast,
       avg(CASE WHEN coalesce(trim(net_generation), '') = '' THEN 1.0 ELSE 0.0 END)
         AS blank_net_generation,
       avg(CASE WHEN coalesce(trim(demand_imputed), '') = '' THEN 1.0 ELSE 0.0 END)
         AS blank_demand_imputed,
       count(DISTINCT ba) AS n_bas
FROM {bronze}.eia_history_balance GROUP BY substr(data_date, 7, 4) ORDER BY year""",
    )
    q["bas_without_forecast"] = (
        "missing",
        f"""SELECT ba_code, count(*) AS n_hours,
       avg(CASE WHEN forecast_mw IS NULL THEN 1.0 ELSE 0.0 END) AS forecast_null_share
FROM {eia} WHERE NOT coalesce(is_region, false)
GROUP BY ba_code HAVING avg(CASE WHEN forecast_mw IS NULL THEN 1.0 ELSE 0.0 END) > 0.5
ORDER BY forecast_null_share DESC""",
    )

    # ---- outliers
    q["ba_hour_outliers"] = (
        "outliers",
        f"""SELECT count(*) AS n_hours,
       count_if(is_outlier) AS n_outlier_hours,
       avg(CASE WHEN is_outlier THEN 1.0 ELSE 0.0 END) AS outlier_share,
       count_if(abs_pct_error > 1.0) AS n_error_over_100pct
FROM {n.g("ba_hour")} WHERE abs_pct_error IS NOT NULL""",
    )
    q["eia_nonpositive_demand"] = (
        "outliers",
        f"""SELECT ba_code, count_if(demand_mw <= 0) AS n_nonpositive,
       count_if(demand_mw = 0) AS n_zero, count_if(demand_mw < 0) AS n_negative,
       min(demand_mw) AS min_demand
FROM {eia} WHERE NOT coalesce(is_region, false)
GROUP BY ba_code HAVING count_if(demand_mw <= 0) > 0 ORDER BY n_nonpositive DESC""",
    )
    q["price_extremes_by_year"] = (
        "outliers",
        f"""SELECT 'rt_' || level AS market,
       year(interval_end_utc) AS year, count(*) AS n,
       count_if(lbmp_usd_mwh > {PRICE_SPIKE}) AS n_spikes_over_1000,
       count_if(lbmp_usd_mwh < 0) AS n_negative, min(lbmp_usd_mwh) AS min, max(lbmp_usd_mwh) AS max
FROM {lbmp} WHERE NOT coalesce(is_lookahead, false)
GROUP BY level, year(interval_end_utc)
UNION ALL
SELECT 'da_zone', year(hour_start_utc), count(*), count_if(lbmp_usd_mwh > {PRICE_SPIKE}),
       count_if(lbmp_usd_mwh < 0), min(lbmp_usd_mwh), max(lbmp_usd_mwh)
FROM {dam} GROUP BY year(hour_start_utc)
ORDER BY market, year""",
    )
    q["top_rt_zone_spikes"] = (
        "outliers",
        f"""SELECT name, interval_end_utc, lbmp_usd_mwh,
       mcl_usd_mwh, mcc_usd_mwh
FROM {lbmp} WHERE level = 'zone' AND NOT coalesce(is_lookahead, false)
ORDER BY lbmp_usd_mwh DESC LIMIT 15""",
    )

    # ---- surprises
    q["dst_and_duplicates_by_source"] = (
        "surprises",
        f"""SELECT source, count(*) AS chunks,
       sum(files) AS files, sum(bronze_rows) AS bronze_rows, sum(silver_rows) AS silver_rows,
       sum(unparsed_ts) AS unparsed_ts, sum(dst_ambiguous) AS dst_ambiguous_rows_resolved,
       sum(dst_gap_dropped) AS dst_gap_rows_dropped, sum(duplicate_rows) AS duplicate_rows_deduped,
       sum(rows_inserted) AS rows_inserted, sum(rows_updated) AS rows_updated
FROM {ops}.batch_chunks GROUP BY source ORDER BY source""",
    )
    q["dst_day_hours_nyc"] = (
        "surprises",
        f"""SELECT local_date, count(*) AS n_hours,
       count(DISTINCT local_hour) AS n_distinct_local_hours
FROM {n.g("nyiso_zone_hour")} WHERE zone = 'N.Y.C.'
GROUP BY local_date HAVING count(*) <> 24 ORDER BY local_date""",
    )
    q["lookahead_revisions_rt_zone"] = (
        "surprises",
        f"""WITH v AS (
  SELECT ptid, ts_utc, lbmp_usd_mwh, is_lookahead,
         ROW_NUMBER() OVER (PARTITION BY ptid, ts_utc ORDER BY fetched_at_utc, row_num) AS k,
         count(*) OVER (PARTITION BY ptid, ts_utc) AS versions
  FROM {bronze}.nyiso_normalized WHERE dataset = 'realtime_zone'
),
first_last AS (
  SELECT ptid, ts_utc, max(versions) AS versions,
         max(CASE WHEN k = 1 THEN lbmp_usd_mwh END) AS first_price,
         max(CASE WHEN k = 1 THEN CAST(is_lookahead AS INT) END) = 1 AS first_was_lookahead,
         max(CASE WHEN k = versions THEN lbmp_usd_mwh END) AS last_price
  FROM v GROUP BY ptid, ts_utc
)
SELECT first_was_lookahead, count(*) AS n_keys, avg(versions) AS avg_versions,
       avg(CASE WHEN first_price <> last_price THEN 1.0 ELSE 0.0 END) AS share_changed,
       percentile_approx(abs(last_price - first_price), array(0.5, 0.9, 0.99)) AS abs_change_q
FROM first_last GROUP BY first_was_lookahead""",
    )
    q["congestion_sign"] = (
        "surprises",
        f"""WITH x AS (
  SELECT interval_end_utc, lbmp_usd_mwh - mcl_usd_mwh AS energy_plus_cong, mcc_usd_mwh AS mcc
  FROM {lbmp}
  WHERE level = 'zone' AND NOT coalesce(is_lookahead, false)
    AND interval_end_utc >= (SELECT max(interval_end_utc) FROM {lbmp}) - INTERVAL 365 DAYS
),
d AS (
  SELECT energy_plus_cong - avg(energy_plus_cong) OVER (PARTITION BY interval_end_utc) AS y,
         mcc - avg(mcc) OVER (PARTITION BY interval_end_utc) AS x
  FROM x
)
SELECT count(*) AS n, regr_slope(y, x) AS slope_lbmp_minus_loss_on_mcc, corr(y, x) AS corr
FROM d""",
    )
    w = n.s("weather_hour")
    q["isd_vs_era5"] = (
        "surprises",
        f"""SELECT count(*) AS n_point_hours, count(DISTINCT o.point_id) AS n_points,
       avg(o.temp_f - r.temp_f) AS mean_isd_minus_era5_f,
       avg(abs(o.temp_f - r.temp_f)) AS mean_abs_diff_f,
       percentile_approx(abs(o.temp_f - r.temp_f), array(0.5, 0.9, 0.99)) AS abs_diff_q,
       corr(o.temp_f, r.temp_f) AS corr
FROM {w} o JOIN {w} r ON r.point_id = o.point_id AND r.ts_utc = o.ts_utc
WHERE o.kind = 'actual' AND r.kind = 'era5' AND o.temp_f IS NOT NULL AND r.temp_f IS NOT NULL""",
    )
    q["dq_suspect_bas"] = (
        "surprises",
        f"""SELECT ba_code, n_hours, bias_pct, dq_suspect
FROM {n.g("ba_quality")} ORDER BY abs(bias_pct) DESC""",
    )
    return q


def _clean(v):
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return None
    if isinstance(v, list | tuple):
        return [_clean(x) for x in v]
    if isinstance(v, dict):
        return {k: _clean(x) for k, x in v.items()}
    if isinstance(v, datetime):
        return v.isoformat()
    if isinstance(v, Decimal):
        return float(v)
    return v


def _rows(df) -> list[dict]:
    return [_clean(r.asDict(recursive=True)) for r in df.collect()]


def _to_csv(rows: list[dict]) -> str:
    buf = io.StringIO()
    if rows:
        w = csv.DictWriter(buf, fieldnames=list(rows[0]))
        w.writeheader()
        for r in rows:
            w.writerow({k: json.dumps(v) if isinstance(v, list) else v for k, v in r.items()})
    return buf.getvalue()


CSV_ITEMS = (
    "rows_per_table_year",
    "abs_pct_error_by_ba",
    "price_extremes_by_year",
    "dst_and_duplicates_by_source",
    "eia_blank_cells",
)


def _highlights(sec: dict) -> dict:
    """A few headline numbers for slides (derived from the sections, no extra queries)."""
    h: dict = {}
    dist, out, sur = sec.get("distributions", {}), sec.get("outliers", {}), sec.get("surprises", {})
    overall = (dist.get("abs_pct_error_overall") or [{}])[0]
    if overall.get("quantiles"):
        h["ba_abs_pct_error_p50"] = overall["quantiles"][QUANTILES.index(0.5)]
        h["ba_abs_pct_error_p90"] = overall["quantiles"][QUANTILES.index(0.9)]
    o = (out.get("ba_hour_outliers") or [{}])[0]
    h["ba_outlier_share"] = o.get("outlier_share")
    h["dq_suspect_bas"] = [
        r["ba_code"] for r in sur.get("dq_suspect_bas", []) if r.get("dq_suspect")
    ]
    rows = sec.get("shape", {}).get("rows_per_table_year", [])
    totals: dict[str, int] = {}
    for r in rows:
        totals[r["table_name"]] = totals.get(r["table_name"], 0) + (r["n_rows"] or 0)
    h["rows_per_table"] = totals
    h["silver_rows_total"] = sum(v for k, v in totals.items() if k.startswith("silver."))
    return h


def run(spark, *, catalog: str = c.CATALOG, prefix: str = c.SCHEMA_PREFIX,
        run_id: str | None = None, only: set[str] | None = None) -> dict:  # fmt: skip
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    run_id = run_id or datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    out_dir = f"{c.volume_root(catalog, prefix)}/exports/eda/{run_id}"
    sections: dict[str, dict] = {}
    errors, timings = {}, {}
    for name, (section, sql) in queries(catalog, prefix).items():
        if only and name not in only:
            continue
        t0 = time.monotonic()
        try:
            sections.setdefault(section, {})[name] = _rows(spark.sql(sql))
        except Exception as exc:  # keep profiling; record the gap
            errors[name] = str(exc)[:500]
        timings[name] = round(time.monotonic() - t0, 1)
        print(json.dumps({"event": "eda_item", "item": name, "seconds": timings[name],
                          "ok": name not in errors}), flush=True)  # fmt: skip
    doc = {
        "run_id": run_id,
        "generated_utc": datetime.now(UTC).isoformat(),
        "catalog": catalog,
        "quantiles": list(QUANTILES),
        "definitions": {
            "abs_pct_error": "|forecast - demand| / demand (Gold ba_hour)",
            "outlier": f"abs_pct_error > {c.OUTLIER_ABS_PCT}",
            "price_spike": f"LBMP > ${PRICE_SPIKE:.0f}/MWh",
            "congestion_sign": "slope of (LBMP - losses) on congestion across zones within each "
            "interval; about -1 means NYISO publishes congestion with the opposite sign "
            "(LBMP = energy + losses - congestion)",
        },
        "highlights": _highlights(sections),
        **sections,
        "errors": errors,
        "seconds": timings,
    }
    os.makedirs(out_dir, exist_ok=True)
    with open(f"{out_dir}/eda.json", "w", encoding="utf-8") as fh:
        json.dump(doc, fh, indent=1, default=str)
    for item in CSV_ITEMS:
        rows = next((s[item] for s in sections.values() if item in s), None)
        if rows:
            with open(f"{out_dir}/{item}.csv", "w", encoding="utf-8", newline="") as fh:
                fh.write(_to_csv(rows))
    return {"path": out_dir, "items": len(timings), "errors": sorted(errors)}
