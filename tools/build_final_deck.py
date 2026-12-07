"""Build the final presentation deck and the speaker scripts from docs/evidence (numbers are
read, never typed).

    python tools/build_final_deck.py
      -> docs/checkin/final/GridWatch_Final.pptx          15 slides + appendix, speaker notes
      -> docs/checkin/final/GridWatch_Final_scripts.md    one script per member, with timings

Both outputs are gitignored (decks and reports stay local). Screenshots are optional: put PNGs
in data/deck/screens/ (q4_live.png, q1_ranking.png) and the deck uses them; otherwise it draws
a placeholder. The two demo slides embed silent screen recordings from data/deck/demos/
(pipeline_demo.mp4, app_demo.mp4); until they exist, the slides show the shot list to record.
Each speaker records their own part and speaks over the demo video (split recording); the
scripts carry time marks for that. tools/freeze_deck.ps1 exports the evidence, builds this, and
sets the videos to play on entry (tools/deck_autoplay.ps1, which needs the local PowerPoint).
Style follows the Week 8 deck: navy title slides, white content slides, light cards, amber
accent, Calibri. Each content slide carries a chip with the stage and the speaker.
"""

from __future__ import annotations

import csv
import json
import re
import shutil
import statistics
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

from lxml import etree
from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.dml.color import RGBColor
from pptx.enum.chart import XL_CHART_TYPE, XL_LABEL_POSITION, XL_LEGEND_POSITION, XL_MARKER_STYLE
from pptx.enum.shapes import MSO_CONNECTOR, MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.oxml.ns import qn
from pptx.util import Inches, Pt

ROOT = Path(__file__).resolve().parents[1]
EV = ROOT / "docs" / "evidence"
OUT_DIR = ROOT / "docs" / "checkin" / "final"
OUT = OUT_DIR / "GridWatch_Final.pptx"
OUT_SCRIPTS = OUT_DIR / "GridWatch_Final_scripts.md"
SCREENS = ROOT / "data" / "deck" / "screens"
DEMOS = ROOT / "data" / "deck" / "demos"
# demo slide -> (silent screen recording, its planned length in seconds)
DEMO_CLIPS = {"pipeline": ("pipeline_demo.mp4", 60), "app": ("app_demo.mp4", 120)}
WPM = 120  # speaking pace for the timings: non-native speakers, with pauses
# The full NYISO nodal history, measured from the source (tools/validate_sources.py, Oct 26;
# docs/plan.md "Data scope"): 261 monthly zips, ~12 GB zipped, ~63 GB raw, ~1 B rows.
NODAL_HISTORY_GB_ZIPPED = 12
NODAL_HISTORY_GB_RAW = 63
CUE = re.compile(r"\[[^\]]*\]")  # [DEMO ...] cues in the notes

NAVY = RGBColor(0x12, 0x24, 0x38)
NAVY_CARD = RGBColor(0x26, 0x3A, 0x4F)
NAVY_LINE = RGBColor(0x3D, 0x52, 0x68)
AMBER = RGBColor(0xF2, 0xA9, 0x00)
BLUE = RGBColor(0x2E, 0x6D, 0xA4)
BLUE_LIGHT = RGBColor(0x9D, 0xBF, 0xDE)
CARD = RGBColor(0xEE, 0xF3, 0xF8)
WHITE = RGBColor(0xFF, 0xFF, 0xFF)
GREY = RGBColor(0x5A, 0x6B, 0x7B)
ICE = RGBColor(0xC9, 0xD6, 0xE3)
GREEN = RGBColor(0x2E, 0x8B, 0x57)
RED = RGBColor(0xC0, 0x39, 0x2B)
FONT = "Calibri"

SPEAKERS = {
    "edgar": ("Edgar Peng", 1, "Real-time streaming"),
    "lewen": ("Lewen Shen", 2, "Batch & lakehouse"),
    "wenyu": ("Wenyu Shi", 3, "Model & warehouse"),
    "xuefei": ("Xuefei Zhong", 4, "Analytics & serving"),
}
ZONE_NAMES = {
    "MHK VL": "Mohawk Valley", "CENTRL": "Central", "CAPITL": "Capital", "HUD VL": "Hudson Valley",
    "NORTH": "North", "GENESE": "Genesee", "WEST": "West", "MILLWD": "Millwood",
    "DUNWOD": "Dunwoodie", "LONGIL": "Long Island", "N.Y.C.": "New York City",
}  # fmt: skip
BIG_ISOS = ["ISNE", "ERCO", "MISO", "PJM", "CISO", "NYIS", "SWPP"]
REGIME_ORDER = ["<20F", "20-35F", "35-50F", "50-65F", "65-80F", "80-90F", ">=90F"]


# ------------------------------------------------------------------ evidence
def jload(rel: str):
    return json.loads((EV / rel).read_text(encoding="utf-8"))


def latest(folder: str, prefix: str) -> Path:
    files = sorted((EV / folder).glob(f"{prefix}_*.json"))
    if not files:
        raise FileNotFoundError(f"no {prefix}_*.json in docs/evidence/{folder}")
    return files[-1]


def rows(rel: str) -> list[dict]:
    with open(EV / rel, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def num(v) -> float:
    return float(v) if v not in (None, "") else float("nan")


def fmt_int(n) -> str:
    return f"{int(round(float(n))):,}"


def millions(n) -> str:
    return f"{float(n) / 1e6:.1f} M"


Q = "warehouse/queries/"
ST = jload("final/stream_summary.json")
LAKE = jload("lake/summary.json")
LAYERS = {r["table_name"]: int(r["row_count"]) for r in LAKE["layer_counts"]}
LAYER_OF = {r["table_name"]: r["layer"] for r in LAKE["layer_counts"]}
REVISIONS = {r["t"]: r for r in jload("lake/revisions.json")}
CROSS = jload("lake/cross_source.json")[0]
EDA = jload("eda/eda.json")
TABLES = jload("warehouse/tables.json")
LOADS = jload("warehouse/loads.json")
NUMBERS = json.loads(latest("numbers", "numbers_check").read_text(encoding="utf-8"))
RECON = json.loads(latest("reconciliation", "reconciliation").read_text(encoding="utf-8"))
KEYS = rows(Q + "check_key_uniqueness.csv")
RANKING = rows(Q + "q1_ba_ranking.csv")
REGIMES = rows(Q + "q1_by_regime.csv")
HEAT = rows(Q + "q1_heatmap.csv")
NYZ = rows(Q + "q1_ny_zones.csv")
BINS = rows(Q + "q2_temp_bins.csv")
REG = rows(Q + "q2_ba_regression.csv")
MISS = rows(Q + "q2_miss_hours.csv")
COST = rows(Q + "q3_zone_cost.csv")
KPIS = rows(Q + "overview_kpis.csv")[0]
LIVE = rows(Q + "q4_live.csv")
BAS = rows(Q + "list_bas.csv")
NODES = rows("scd2/price_node_lifecycle.csv")
WH_SUMMARY = jload("warehouse/summary.json")
Q1_NY_SQL = ROOT / "app" / "sql" / "q1_ny_zones.sql"
N_TESTS = sum(
    line.startswith("def test_")
    for f in (ROOT / "tests").glob("test_*.py")
    for line in f.read_text(encoding="utf-8").splitlines()
)


# ------------------------------------------------------------------ derived numbers
def derive() -> dict:
    d: dict = {}
    # stream
    sc = ST["status_counts"]
    d["polls"] = ST["poll_results"]
    d["landed"], d["not_modified"] = sc.get("landed", 0), sc.get("not_modified", 0)
    d["unchanged"], d["not_published"] = sc.get("unchanged", 0), sc.get("not_published", 0)
    d["poll_errors"] = sc.get("error", 0)
    d["lag_min"] = round(ST["pal_lag_seconds_median"] / 60)
    d["eia_lag_min"] = round(ST["eia_lag_seconds_median"] / 60)
    secs = sorted(q["seconds"] for q in WH_SUMMARY["queries"])
    d["n_queries"], d["q_median"], d["q_max"] = len(secs), statistics.median(secs), secs[-1]
    d["q_sql_lines"] = len(Q1_NY_SQL.read_text(encoding="utf-8").splitlines())
    d["gcs_objects"] = ST["gcs_raw_objects"] + ST["gcs_normalized_objects"]
    d["gcs_gb"] = ST["gcs_bytes_total"] / 1e9
    d["stream_days"] = (
        _ts(ST["last_execution_utc"]) - _ts(ST["first_execution_utc"])
    ).total_seconds() / 86400
    # revisions
    la = {r["first_was_lookahead"]: r for r in EDA["surprises"]["lookahead_revisions_rt_zone"]}
    d["la_changed"] = float(la[True]["share_changed"])
    d["la_versions"] = float(la[True]["avg_versions"])
    d["after_changed"] = float(la[False]["share_changed"])
    eia = REVISIONS["eia_ba_hour"]
    d["eia_keys"], d["eia_revised"] = int(eia["keys"]), int(eia["revised_keys"])
    d["eia_max_rev"] = int(eia["max_revisions"])
    # lake
    d["silver_rows"] = sum(n for t, n in LAYERS.items() if LAYER_OF[t] == "silver")
    d["bronze_stream_rows"] = sum(n for t, n in LAYERS.items() if LAYER_OF[t] == "bronze")
    d["gold_rows"] = sum(n for t, n in LAYERS.items() if LAYER_OF[t] == "gold")
    dst = EDA["surprises"]["dst_and_duplicates_by_source"]
    d["dst_resolved"] = sum(int(r["dst_ambiguous_rows_resolved"]) for r in dst)
    d["deduped"] = sum(int(r["duplicate_rows_deduped"]) for r in dst)
    d["history_files"] = sum(int(r["files"]) for r in dst)
    d["bronze_history_rows"] = sum(int(r["bronze_rows"]) for r in dst)
    d["history_sources"] = len(dst)
    d["bronze_rows"] = d["bronze_history_rows"] + d["bronze_stream_rows"]
    days = EDA["surprises"]["dst_day_hours_nyc"]  # NYC days with != 24 hours
    d["dst_fall_days"] = sum(r["n_hours"] == 25 and r["n_distinct_local_hours"] == 24 for r in days)
    d["dst_spring_days"] = sum(r["n_hours"] == 23 for r in days)
    # EDA
    ov = EDA["distributions"]["abs_pct_error_overall"][0]
    qs = dict(zip(EDA["quantiles"], ov["quantiles"], strict=True))
    d["ape_p50"], d["ape_p90"], d["ape_p99"] = qs[0.5], qs[0.9], qs[0.99]
    d["ape_quantiles"], d["ape_mean"] = ov["quantiles"], float(ov["mean"])
    d["n_profiled"] = int(ov["n_hours"])
    d["silver_tables"] = sum(LAYER_OF[t] == "silver" for t in LAYERS)
    out = EDA["outliers"]["ba_hour_outliers"][0]
    d["outlier_share"] = float(out["outlier_share"])
    d["over_100"] = int(out["n_error_over_100pct"])
    d["suspects"] = EDA["highlights"]["dq_suspect_bas"]
    sus = {r["ba_code"]: float(r["bias_pct"]) for r in EDA["surprises"]["dq_suspect_bas"]}
    d["worst_suspect"] = min(d["suspects"], key=lambda b: sus.get(b, 0))
    d["worst_suspect_bias"] = sus[d["worst_suspect"]]
    nonpos = EDA["outliers"]["eia_nonpositive_demand"][0]
    d["nonpos_ba"], d["nonpos_hours"] = nonpos["ba_code"], int(nonpos["n_nonpositive"])
    blanks = EDA["missing"]["eia_blank_cells"]
    d["blank_years"] = [
        (r["year"], float(r["blank_demand"]), float(r["blank_forecast"])) for r in blanks
    ]
    d["blank_demand_mean"] = statistics.mean(b for _, b, _ in d["blank_years"])
    isd = EDA["surprises"]["isd_vs_era5"][0]
    d["isd_corr"], d["isd_mad"] = float(isd["corr"]), float(isd["mean_abs_diff_f"])
    d["isd_n"] = int(isd["n_point_hours"])
    d["cong_slope"] = float(EDA["surprises"]["congestion_sign"][0]["slope_lbmp_minus_loss_on_mcc"])
    d["cross_median"] = float(CROSS["median_abs_diff_pct"])
    d["cross_hours"] = int(CROSS["hours"])
    # warehouse and checks
    d["recon_checks"], d["recon_failed"] = RECON["checks"], RECON["failed"]
    d["num_cmp"], d["num_failed"] = NUMBERS["comparisons"], NUMBERS["failed"]
    d["key_checks"] = len(KEYS)
    d["key_passed"] = sum(num(r["VALUE"]) == num(r["EXPECTED"]) for r in KEYS)
    bah = next(r for r in LOADS if r["TABLE_NAME"] == "ba_hour" and r["STATUS"] == "MERGED")
    d["loaded"], d["merged"], d["load_runs"] = bah["ROWS_LOADED"], bah["ROWS_MERGED"], bah["N_RUNS"]
    d["fact_rows"] = {t: v["rows"] for t, v in TABLES.items()}
    d["retired_bas"] = sum(r["IS_RETIRED"] == "True" for r in BAS)
    d["n_bas"] = len(BAS)
    d["active_bas"] = d["n_bas"] - d["retired_bas"]
    d["nodes_new"] = sum(r["VALID_FROM"] > "2000-01-01T00:00:00" for r in NODES)
    d["nodes_closed"] = sum(r["VALID_TO"] < "9999" for r in NODES)
    newest = max(NODES, key=lambda r: r["VALID_FROM"])
    d["newest_node_date"] = newest["VALID_FROM"][:10]
    nd = _ts(newest["VALID_FROM"][:10] + "T00:00:00")
    d["newest_node_spoken"] = f"{nd:%B} {nd.day}"
    d["newest_nodes"] = [
        r["NODE_NAME"] for r in NODES if r["VALID_FROM"][:10] == d["newest_node_date"]
    ]
    # Q1
    rk = sorted(RANKING, key=lambda r: -num(r["MEDIAN_APE"]))
    d["worst5"] = rk[:5]
    d["isos"] = [r for r in rk if r["BA_CODE"] in BIG_ISOS]
    d["n_ranked"] = len(rk)
    d["median_ape"] = num(KPIS["MEDIAN_APE"])
    reg = {(r["REGIME_LABEL"], r["SEASON"]): num(r["MEDIAN_APE"]) for r in REGIMES}
    d["regime"] = reg
    summer = {k: v for (k, s), v in reg.items() if s == "summer"}
    winter = {k: v for (k, s), v in reg.items() if s == "winter"}
    d["summer_min"] = min(summer.items(), key=lambda kv: kv[1])
    d["summer_hot"] = summer.get(">=90F")
    d["winter_min"] = min(winter.items(), key=lambda kv: kv[1])
    d["winter_cold"] = winter.get("<20F")
    worst_hours = [r for r in HEAT if r["HOUR_RANK_IN_SEASON"] == "1"]
    d["worst_hours"] = {
        r["SEASON"]: (int(r["LOCAL_HOUR"]), num(r["MEDIAN_APE"])) for r in worst_hours
    }
    nz = sorted(NYZ, key=lambda r: -num(r["MAPE"]))
    d["nyz"] = nz
    d["sys_mape"] = statistics.mean(num(r["SYSTEM_MAPE_EIA"]) for r in NYZ)
    d["nyz_above"] = sum(num(r["MAPE"]) > d["sys_mape"] for r in NYZ)
    # Q2
    d["bins"] = BINS
    d["bin_lift"] = num(BINS[-1]["LIFT_VS_FIRST_BIN"])
    best = max(REG, key=lambda r: num(r["R2_ABS"]))
    d["r2_max"], d["r2_max_ba"] = num(best["R2_ABS"]), best["BA_CODE"]
    d["r2_median"] = statistics.median(num(r["R2_ABS"]) for r in REG)
    lifts = [num(r["TEMP_ERR_LIFT"]) for r in MISS]
    d["miss_share_up"] = sum(x > 1 for x in lifts) / len(lifts)
    d["miss_lift_median"] = statistics.median(lifts)
    d["miss_top"] = sorted(MISS, key=lambda r: -num(r["TEMP_ERR_LIFT"]))[:4]
    # Q3
    by_zone = {r["ZONE_NAME"]: r for r in COST}
    nyc = by_zone["N.Y.C."]
    d["nyc_gap_miss"], d["nyc_gap_normal"] = num(nyc["AVG_GAP_MISS"]), num(nyc["AVG_GAP_NORMAL"])
    d["nyc_cost_miss"], d["nyc_cost_normal"] = (
        num(nyc["COST_PER_MISS_HOUR"]), num(nyc["COST_PER_NORMAL_HOUR"])
    )  # fmt: skip
    n_m = sum(num(r["N_MISS_HOURS"]) for r in COST)
    n_n = sum(num(r["N_NORMAL_HOURS"]) for r in COST)
    c_m = sum(num(r["COST_USD_MISS"]) for r in COST)
    c_n = sum(num(r["COST_USD_NORMAL"]) for r in COST)
    d["miss_hour_share"], d["miss_cost_share"] = n_m / (n_m + n_n), c_m / (c_m + c_n)
    d["cost_rows"] = sorted(COST, key=lambda r: -num(r["COST_PER_MISS_HOUR"]))
    # Q4
    judged = [r for r in LIVE if r["ABS_PCT_ERROR"] not in ("", None)]
    d["live_rows"] = len(judged)
    d["live_alert"] = sum(r["SEVERITY"] == "alert" for r in judged)
    d["live_elevated"] = sum(r["SEVERITY"] == "elevated" for r in judged)
    d["live_entities"] = len({r["ENTITY"] for r in LIVE})
    return d


def _ts(s: str):
    from datetime import datetime

    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def pct(x: float, digits: int = 1) -> str:
    return f"{x * 100:.{digits}f}%"


def signed_pct(x: float, digits: int = 0) -> str:
    return f"{x * 100:+.{digits}f}%".replace("-", "\u2212")


def money(x: float) -> str:
    sign = "+" if x >= 0 else "\u2212"
    return f"{sign}${abs(x):,.2f}"


def spoken_band(label: str) -> str:
    """'>=10F' -> '10 degrees or more', '0-1F' -> '0 to 1 degrees' (for the spoken script)."""
    s = label.rstrip("F")
    if s.startswith(">="):
        return f"{s[2:]} degrees or more"
    if s.startswith("<"):
        return f"less than {s[1:]} degrees"
    return s.replace("-", " to ") + " degrees"


def spoken_m(n) -> str:
    """307_100_000 -> '307 million' (easier to say than '307.1 M')."""
    return f"{float(n) / 1e6:,.0f} million"


def hour_label(h: int) -> str:
    return f"{(h % 12) or 12} {'am' if h < 12 else 'pm'}"


# ------------------------------------------------------------------ drawing helpers
def bg(slide, color):
    fill = slide.background.fill
    fill.solid()
    fill.fore_color.rgb = color


def box(slide, x, y, w, h, fill=None, line=None, shape=MSO_SHAPE.ROUNDED_RECTANGLE, dash=False,
        radius=0.06):  # fmt: skip
    shp = slide.shapes.add_shape(shape, Inches(x), Inches(y), Inches(w), Inches(h))
    if shape == MSO_SHAPE.ROUNDED_RECTANGLE:
        shp.adjustments[0] = radius
    if fill is None:
        shp.fill.background()
    else:
        shp.fill.solid()
        shp.fill.fore_color.rgb = fill
    if line is None:
        shp.line.fill.background()
    else:
        shp.line.color.rgb = line
        shp.line.width = Pt(1.25)
        if dash:
            from pptx.enum.dml import MSO_LINE

            shp.line.dash_style = MSO_LINE.DASH
    shp.shadow.inherit = False
    shp.text_frame.text = ""
    return shp


def text(slide, x, y, w, h, runs, *, size=16, color=NAVY, bold=False, align=PP_ALIGN.LEFT,
         anchor=MSO_ANCHOR.TOP, margin=0.0, space_after=0):  # fmt: skip
    """`runs`: str, or list of paragraphs; a paragraph is str or list of (text, opts) runs."""
    tb = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = tb.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = anchor
    for side in ("left", "right", "top", "bottom"):
        setattr(tf, f"margin_{side}", Inches(margin))
    paras = [runs] if isinstance(runs, str) else runs
    for i, para in enumerate(paras):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.alignment = align
        p.space_after = Pt(space_after)
        for chunk, opts in [(para, {})] if isinstance(para, str) else para:
            r = p.add_run()
            r.text = chunk
            f = r.font
            f.name = FONT
            f.size = Pt(opts.get("size", size))
            f.bold = opts.get("bold", bold)
            f.italic = opts.get("italic", False)
            f.color.rgb = opts.get("color", color)
    return tb


def arrow(slide, x1, y1, x2, y2, color=GREY, width=1.75):
    c = slide.shapes.add_connector(
        MSO_CONNECTOR.STRAIGHT, Inches(x1), Inches(y1), Inches(x2), Inches(y2)
    )
    c.line.color.rgb = color
    c.line.width = Pt(width)
    tail = etree.SubElement(c.line._get_or_add_ln(), qn("a:tailEnd"))
    tail.set("type", "triangle")
    tail.set("w", "med")
    tail.set("len", "med")
    return c


def stat(slide, x, y, w, h, big, label, *, dark=False, big_size=30, big_h=0.62):
    """A stat card: big number on top, label under it."""
    box(slide, x, y, w, h, fill=NAVY_CARD if dark else CARD, line=NAVY_LINE if dark else None)
    text(slide, x + 0.18, y + 0.1, w - 0.36, big_h, big, size=big_size, bold=True,
         color=AMBER if dark else BLUE, anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
    text(slide, x + 0.18, y + 0.12 + big_h, w - 0.36, h - big_h - 0.2, label, size=12,
         color=WHITE if dark else NAVY)  # fmt: skip


def picture_or_placeholder(slide, name, x, y, w, h, what):
    path = SCREENS / name
    if path.exists():
        from PIL import Image

        with Image.open(path) as im:
            iw, ih = im.size
        scale = min(w / iw, h / ih)
        pw, ph = iw * scale, ih * scale
        pic = slide.shapes.add_picture(
            str(path), Inches(x + (w - pw) / 2), Inches(y + (h - ph) / 2), Inches(pw), Inches(ph)
        )
        pic.line.color.rgb = ICE
        return pic
    box(slide, x, y, w, h, fill=CARD, line=BLUE, dash=True)
    text(slide, x, y, w, h, [f"Screenshot: {what}", f"(data/deck/screens/{name})"], size=14,
         color=GREY, align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
    return None


# ------------------------------------------------------------------ charts
def _chart_title(ch, t):
    ch.has_title = True
    ch.chart_title.text_frame.text = t
    r = ch.chart_title.text_frame.paragraphs[0].runs[0]
    r.font.size, r.font.bold, r.font.color.rgb, r.font.name = Pt(13), True, NAVY, FONT


def _axes(ch, *, value_visible=False, fmt='0"%"', vmax=None, vmin=0, cat_size=11):
    ca, va = ch.category_axis, ch.value_axis
    ca.tick_labels.font.size, ca.tick_labels.font.color.rgb = Pt(cat_size), GREY
    ca.tick_labels.font.name = FONT
    ca.format.line.color.rgb = ICE
    ca.has_major_gridlines = False
    va.visible = value_visible
    va.has_major_gridlines = value_visible
    if value_visible:
        va.major_gridlines.format.line.color.rgb = ICE
        va.tick_labels.font.size, va.tick_labels.font.color.rgb = Pt(10), GREY
        va.tick_labels.number_format, va.tick_labels.number_format_is_linked = fmt, False
        va.format.line.fill.background()
    if vmax is not None:
        va.maximum_scale = vmax
    if vmin is not None:
        va.minimum_scale = vmin


def bar_chart(slide, x, y, w, h, cats, series, *, title, kind=XL_CHART_TYPE.BAR_CLUSTERED,
              fmt='0.0"%"', colors=(BLUE,), point_colors=None, vmax=None, legend=False,
              gap=45, labels=True, label_size=10.5, cat_size=11, value_axis=False,
              axis_fmt='0"%"'):  # fmt: skip
    cd = CategoryChartData()
    cd.categories = cats
    for name, vals in series:
        cd.add_series(name, vals)
    ch = slide.shapes.add_chart(kind, Inches(x), Inches(y), Inches(w), Inches(h), cd).chart
    _chart_title(ch, title)
    ch.has_legend = legend
    if legend:
        ch.legend.position = XL_LEGEND_POSITION.BOTTOM
        ch.legend.include_in_layout = False
        ch.legend.font.size, ch.legend.font.name = Pt(11), FONT
        ch.legend.font.color.rgb = GREY
    plot = ch.plots[0]
    plot.gap_width = gap
    if len(series) > 1:
        plot.overlap = -10
    if labels:
        plot.has_data_labels = True
        dl = plot.data_labels
        dl.number_format, dl.number_format_is_linked = fmt, False
        dl.position = XL_LABEL_POSITION.OUTSIDE_END
        dl.font.size, dl.font.color.rgb, dl.font.name = Pt(label_size), NAVY, FONT
    for i, ser in enumerate(plot.series):
        ser.format.fill.solid()
        ser.format.fill.fore_color.rgb = colors[i % len(colors)]
    if point_colors:
        for i, c in enumerate(point_colors):
            pt = plot.series[0].points[i]
            pt.format.fill.solid()
            pt.format.fill.fore_color.rgb = c
    _axes(ch, value_visible=value_axis, fmt=axis_fmt, vmax=vmax, cat_size=cat_size)
    if kind == XL_CHART_TYPE.BAR_CLUSTERED:
        ch.category_axis.reverse_order = True  # first category on top
    return ch


def line_chart(slide, x, y, w, h, cats, series, *, title, colors, fmt='0.0"%"', vmin=None,
               vmax=None):  # fmt: skip
    cd = CategoryChartData()
    cd.categories = cats
    for name, vals in series:
        cd.add_series(name, vals)
    ch = slide.shapes.add_chart(
        XL_CHART_TYPE.LINE_MARKERS, Inches(x), Inches(y), Inches(w), Inches(h), cd
    ).chart
    _chart_title(ch, title)
    ch.has_legend = True
    ch.legend.position = XL_LEGEND_POSITION.BOTTOM
    ch.legend.include_in_layout = False
    ch.legend.font.size, ch.legend.font.name, ch.legend.font.color.rgb = Pt(11), FONT, GREY
    for i, ser in enumerate(ch.plots[0].series):
        c = colors[i % len(colors)]
        ser.smooth = False
        ser.format.line.color.rgb = c
        ser.format.line.width = Pt(2.25)
        ser.marker.style = XL_MARKER_STYLE.CIRCLE
        ser.marker.size = 6
        ser.marker.format.fill.solid()
        ser.marker.format.fill.fore_color.rgb = c
        ser.marker.format.line.color.rgb = c
    _axes(ch, value_visible=True, fmt=fmt, vmin=vmin, vmax=vmax)
    return ch


# ------------------------------------------------------------------ deck frame
@dataclass
class Deck:
    prs: Presentation = field(default_factory=Presentation)
    script: list = field(default_factory=list)  # (speaker, slide no, title, notes, seconds)

    def __post_init__(self):
        self.prs.slide_width, self.prs.slide_height = Inches(13.333), Inches(7.5)
        self.blank = self.prs.slide_layouts[6]

    def slide(self, speaker: str | None, heading: str, *, dark=False, appendix=False):
        s = self.prs.slides.add_slide(self.blank)
        n = len(self.prs.slides)
        bg(s, NAVY if dark else WHITE)
        if heading and not dark:
            text(s, 0.6, 0.5, 12.1, 0.85, heading, size=30, bold=True,
                 anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
        if speaker and not dark:
            name, stage, what = SPEAKERS[speaker]
            label = f"STAGE {stage}  ·  {what.upper()}  ·  {name.split()[0]}"
            box(s, 0.6, 0.2, 4.6, 0.32, fill=AMBER, radius=0.5)
            text(s, 0.6, 0.2, 4.6, 0.32, label, size=10.5, bold=True, align=PP_ALIGN.CENTER,
                 anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
        if appendix and not dark:
            box(s, 0.6, 0.2, 1.6, 0.32, fill=GREY, radius=0.5)
            text(s, 0.6, 0.2, 1.6, 0.32, "APPENDIX", size=10.5, bold=True, color=WHITE,
                 align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
        c = ICE if dark else GREY
        text(s, 0.6, 7.02, 7, 0.3, "GridWatch  ·  Team 5 Jet2 Holiday  ·  ADSP 31011 final",
             size=10, color=c)  # fmt: skip
        text(s, 12.2, 7.02, 0.5, 0.3, str(n), size=10, color=c, align=PP_ALIGN.RIGHT)
        s._gw = (speaker, n, heading)
        return s

    def notes(self, s, body: str, seconds: float | None = None):
        """`seconds`: a fixed duration (a demo slide lasts as long as its video), else words/WPM."""
        s.notes_slide.notes_text_frame.text = body
        speaker, n, heading = s._gw
        self.script.append((speaker, n, heading, body, seconds))


# ------------------------------------------------------------------ slides
def s_title(deck: Deck, d: dict):
    s = deck.slide("edgar", "Title", dark=True)  # dark slides do not draw the heading
    text(s, 0.8, 1.15, 11.5, 1.1, "GridWatch", size=60, bold=True, color=WHITE)
    text(s, 0.8, 2.3, 11.6, 1.2,
         "When, where and in what weather do day-ahead load forecasts miss, what does a miss "
         "cost, and can we flag misses live?", size=24, color=ICE)  # fmt: skip
    box(s, 0.8, 3.65, 1.4, 0.08, fill=AMBER, shape=MSO_SHAPE.RECTANGLE)
    cw = 2.85
    for i, key in enumerate(SPEAKERS):
        name, stage, what = SPEAKERS[key]
        x = 0.8 + i * (cw + 0.12)
        box(s, x, 4.2, cw, 1.25, fill=NAVY_CARD, line=NAVY_LINE)
        text(s, x + 0.2, 4.3, cw - 0.4, 0.35, f"STAGE {stage}", size=11, bold=True, color=AMBER)
        text(s, x + 0.2, 4.62, cw - 0.4, 0.4, name, size=18, bold=True, color=WHITE)
        text(s, x + 0.2, 5.0, cw - 0.4, 0.35, what, size=13, color=ICE)
    text(s, 0.8, 5.95, 11.8, 0.4,
         "Team 5 “Jet2 Holiday”  ·  ADSP 31011 Cloud-Native Data Engineering  ·  "
         "University of Chicago, Autumn 2026", size=14, color=ICE)  # fmt: skip
    text(s, 0.8, 6.35, 11.8, 0.4,
         "Sources: U.S. Energy Information Administration (EIA-930); NYISO public market data; "
         "Open-Meteo (CC BY 4.0); NOAA ISD; U.S. Census Bureau.", size=11, color=GREY)  # fmt: skip
    deck.notes(s,
        "Hi, we are Team 5, and our project is GridWatch. Each of us built one stage of the "
        "pipeline and will present it. I am Edgar, and I built the streaming. Lewen built the "
        "lakehouse, Wenyu built the data model, and Xuefei built the analytics and the "
        "app.")  # fmt: skip


def s_problem(deck: Deck, d: dict):
    s = deck.slide("edgar", "The problem: day-ahead forecasts miss, and someone pays")
    cards = [
        ("WHO HAS IT", f"Day-ahead planners and reliability engineers at the {d['active_bas']} "
                       "U.S. balancing authorities, and New York market participants who buy "
                       "power a day ahead."),
        ("WHY IT MATTERS", "Every day plants are committed against a forecast. A miss high "
                           "wastes committed plants; a miss low forces real-time purchases, "
                           "emergency actions or load shed."),
        ("WHAT A GOOD ANSWER CHANGES", "Planners know where, when and in what weather to hold "
                                       "extra reserve, see an unusual miss while the day is "
                                       "running, and know where a better forecast pays."),
    ]  # fmt: skip
    for i, (head, body) in enumerate(cards):
        y = 1.55 + i * 1.72
        box(s, 0.6, y, 5.6, 1.58, fill=NAVY)
        text(s, 0.82, y + 0.14, 5.2, 0.32, head, size=12, bold=True, color=AMBER)
        text(s, 0.82, y + 0.5, 5.2, 1.05, body, size=13.5, color=WHITE)
    qs = [
        ("Q1", "Where & when", "Which operators miss most, by season, hour and temperature, "
                               "2015–2026?"),
        ("Q2", "Why", "How much of a miss follows the weather forecast's own error?"),
        ("Q3", "Cost", "In New York, what does a miss cost, from the day-ahead vs real-time "
                       "price gap?"),
        ("Q4", "Now", "Alert live when the error beats that operator's normal level for "
                      "that month and hour."),
    ]  # fmt: skip
    for i, (q, head, body) in enumerate(qs):
        x, y = 6.55 + (i % 2) * 3.13, 1.55 + (i // 2) * 2.6
        box(s, x, y, 3.03, 2.45, fill=CARD)
        text(s, x + 0.2, y + 0.15, 1.0, 0.55, q, size=28, bold=True, color=AMBER)
        text(s, x + 0.2, y + 0.78, 2.7, 0.4, head, size=17, bold=True)
        text(s, x + 0.2, y + 1.2, 2.68, 1.2, body, size=13)
    deck.notes(s,
        f"Every day, the {d['active_bas']} U.S. grid operators plan their power plants with a "
        f"day-ahead demand forecast. When the forecast is wrong, someone pays. Our audience is "
        f"the planners at these operators. A good answer tells them where, when and in what "
        f"weather to keep extra reserve. So we ask four questions: where and when do forecasts "
        f"miss, why, what does a miss cost, and can we see it live?")  # fmt: skip


def s_sources(deck: Deck, d: dict):
    s = deck.slide("edgar", "Five public sources: big, live, and revised after the fact")
    heads = ["Source", "What we use", "Size and rate", "How we get it", "Rights", "The hard part"]
    widths = [1.35, 2.35, 2.75, 2.3, 1.35, 2.05]
    rows_ = [
        ("EIA-930", f"Demand and day-ahead forecast, hourly: {d['n_bas']} BAs since 2015, "
                    f"{d['active_bas']} today",
         f"{millions(LAYERS['eia_ba_hour'])} BA-hours; live ~{fmt_int(ST['eia_records_last'])} "
         f"records per hourly poll, ~{d['eia_lag_min']} min behind",
         "Bulk half-year CSVs (backfill job); API v2, key in Secret Manager, re-read 48 h",
         "Public domain", "Blank cells, outliers, revisions, a day-long API outage"),
        ("NYISO", "5-min load and real-time prices, day-ahead prices and load forecast; 11 "
                  "zones, ~750 nodes",
         f"{millions(LAYERS['nyiso_lbmp_5min'])} 5-min prices loaded; full nodal history "
         f"~{NODAL_HISTORY_GB_ZIPPED} GB zipped, ~1 B rows; a new interval every 3–5 min, "
         f"~{d['lag_min']} min behind",
         "Daily CSVs polled every 5 min; monthly zips for history; no key",
         "Public, no license: academic use, raw files not shared",
         "Look-ahead prices rewritten; DST; Eastern-date file names"),
        ("NOAA ISD", "Hourly station temperature at 120 weather points, 2015 →",
         f"Part of {millions(LAYERS['weather_hour'])} weather point-hours",
         "ISD-Lite files from the AWS open-data bucket", "Public domain",
         "Station gaps; stations ≠ grid cells"),
        ("Open-Meteo", "ERA5 actual and GFS day-ahead forecast temperature, 2023-07 →",
         "Same 120 points; free tier < 10,000 calls a day",
         "Archive and previous-runs APIs, one run per day under the quota", "CC BY 4.0",
         "Forecast archive starts in 2021; per-IP quota"),
        ("Census", "City populations (~20,000 places) to weight each BA's weather points",
         "One CSV + the place gazetteer", "Download; SCD2 weights in Cloud SQL",
         "Public domain", "Mapping cities to operators"),
    ]  # fmt: skip
    x0, y = 0.6, 1.5
    x = x0
    for h, w in zip(heads, widths, strict=True):
        text(s, x + 0.08, y, w - 0.1, 0.32, h.upper(), size=10.5, bold=True, color=BLUE)
        x += w
    y += 0.38
    for i, row in enumerate(rows_):
        rh = 0.78
        box(s, x0, y, sum(widths), rh, fill=CARD if i % 2 == 0 else WHITE, line=ICE)
        x = x0
        for j, (cell, w) in enumerate(zip(row, widths, strict=True)):
            text(s, x + 0.08, y + 0.04, w - 0.14, rh - 0.08, cell, size=13 if j == 0 else 10.5,
                 bold=j == 0, color=NAVY, anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
            x += w
        y += rh + 0.05
    box(s, x0, y + 0.08, sum(widths), 0.6, fill=NAVY)
    text(s, x0 + 0.2, y + 0.08, sum(widths) - 0.4, 0.6,
         [[("Big data, both ways  ", {"bold": True, "color": AMBER}),
           (f"{millions(d['silver_rows'])} Silver rows (the full nodal history alone is ~1 B rows, "
            f"~{NODAL_HISTORY_GB_RAW} GB raw), plus a live feed polled every 5 minutes.",
            {"color": WHITE})]],
         size=13, anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
    deck.notes(s,
        "We use five public sources. EIA gives hourly demand and forecasts for every operator "
        "since 2015. NYISO gives five-minute load and prices for New York. Its full price "
        "history is about one billion rows, and we poll it every five minutes. So this is big "
        "data and streaming. Weather comes from NOAA and Open-Meteo, and the Census gives "
        "population weights. The hard part: the sources change their data after they publish "
        "it.")  # fmt: skip


def s_architecture(deck: Deck, d: dict):
    s = deck.slide("edgar", "One cloud tool per job, end to end")
    cols = [
        ("INGEST", "Cloud Run jobs", "Docker pollers on Cloud Scheduler: NYISO every 5 min, "
                                     "EIA hourly",
         "short jobs that run to completion; Databricks Free Edition cannot reach these APIs",
         1),
        ("LAND", "Cloud Storage + Pub/Sub", "raw files under idempotent names; one event per "
                                           "landed batch",
         "a cheap, durable raw copy; events decouple landing from processing", 1),
        ("TRANSFORM", "Databricks", "Auto Loader + Structured Streaming into Bronze → Silver → "
                                    "Gold Delta",
         "Spark streaming and Delta MERGE at 300 M rows, on a free tier", 2),
        ("WAREHOUSE", "Snowflake", "star schema GRIDWATCH.DW, MERGE loads, hourly task",
         "SQL for analysts; an XSMALL warehouse that suspends after 60 s", 3),
        ("SERVE", "Streamlit + Claude", "app on the warehouse; Claude over a read-only MCP "
                                        "server",
         "runs next to the data; MCP gives Claude guarded, read-only access", 4),
    ]  # fmt: skip
    cw, gap, y0, ch = 2.22, 0.25, 1.5, 3.05
    stage_color = {1: AMBER, 2: BLUE, 3: GREEN, 4: RED}
    for i, (job, tool, body, why, stage) in enumerate(cols):
        x = 0.6 + i * (cw + gap)
        box(s, x, y0, cw, ch, fill=NAVY)
        text(s, x + 0.18, y0 + 0.13, cw - 0.36, 0.3, job, size=11, bold=True, color=AMBER)
        text(s, x + 0.18, y0 + 0.42, cw - 0.36, 0.7, tool, size=16, bold=True, color=WHITE)
        text(s, x + 0.18, y0 + 1.12, cw - 0.36, 0.95, body, size=11.5, color=ICE)
        text(s, x + 0.18, y0 + 2.02, cw - 0.36, 1.0,
             [[("Why  ", {"bold": True, "color": AMBER}), (why, {"color": WHITE})]],
             size=10.5)  # fmt: skip
        box(s, x, y0 + ch + 0.08, cw, 0.1, fill=stage_color[stage], shape=MSO_SHAPE.RECTANGLE)
        if i < len(cols) - 1:
            arrow(s, x + cw + 0.02, y0 + ch / 2, x + cw + gap - 0.02, y0 + ch / 2)
    ox, oy, ow, oh = 0.6 + 2 * (cw + gap) + 0.6, 5.05, 3.1, 1.25
    box(s, ox, oy, ow, oh, fill=CARD, line=GREEN)
    text(s, ox + 0.18, oy + 0.08, ow - 0.3, 0.3, "OPERATIONAL STORE", size=11, bold=True,
         color=GREEN)  # fmt: skip
    text(s, ox + 0.18, oy + 0.36, ow - 0.3, 0.88,
         ["Cloud SQL PostgreSQL: reference data (BAs, zones, nodes, weather weights).",
          [("Why  ", {"bold": True, "color": GREEN}),
           ("a normalized source of truth, with SCD2 history.", {})]],
         size=11)  # fmt: skip
    arrow(s, ox + 0.5, oy, ox + 0.5, y0 + ch + 0.2, color=GREEN)
    arrow(s, ox + ow - 0.5, oy, ox + ow - 0.5, y0 + ch + 0.2, color=GREEN)
    text(s, 0.6, 5.0, 5.4, 1.3,
         [[("Deploy  ", {"bold": True, "color": BLUE}),
           ("GitHub Actions: ruff + pytest on every push, then Docker image → Artifact Registry "
            "→ Cloud Run (keyless, Workload Identity).", {})],
          [("Re-deploy  ", {"bold": True, "color": BLUE}),
           ("every resource, DDL and job is a script in the repo (README, in order).", {})]],
         size=12, space_after=6)  # fmt: skip
    legend = [(AMBER, "Stage 1 Edgar"), (BLUE, "Stage 2 Lewen"), (GREEN, "Stage 3 Wenyu"),
              (RED, "Stage 4 Xuefei")]  # fmt: skip
    for i, (c, lab) in enumerate(legend):
        x = 0.6 + i * 1.75
        box(s, x, 6.55, 0.3, 0.14, fill=c, shape=MSO_SHAPE.RECTANGLE)
        text(s, x + 0.38, 6.47, 1.35, 0.3, lab, size=10.5, color=GREY)
    deck.notes(s,
        "This is our pipeline, and each tool has one job. Cloud Run runs our pollers on a "
        "schedule. Raw files go to Cloud Storage, and Pub/Sub announces each new file. "
        "Databricks cleans and joins the data with Spark. Cloud SQL keeps the reference data "
        "with its history. Snowflake is the warehouse, and the app and Claude read from it. "
        "GitHub Actions tests and deploys every change.")  # fmt: skip


def s_streaming(deck: Deck, d: dict):
    s = deck.slide("edgar", "Streaming: poll every 5 minutes, land every version exactly once")
    steps = [
        ("Poll", "Conditional GET with ETag / Last-Modified: an unchanged file costs one 304."),
        ("Land", "Name = content hash, so a re-run or a retry rewrites nothing."),
        ("Announce", "One Pub/Sub event per landed batch; a sync job copies it to the Databricks "
                     "Volume and acks."),
        ("Process", "Auto Loader, trigger availableNow every 15 min, checkpointed; foreachBatch "
                    "MERGE into Silver."),
        ("Bound", "Retries with backoff honour 429 / Retry-After, inside a deadline below the "
                  "Cloud Run timeout."),
    ]  # fmt: skip
    for i, (head, body) in enumerate(steps):
        y = 1.55 + i * 0.98
        box(s, 0.6, y, 0.5, 0.5, fill=AMBER, shape=MSO_SHAPE.OVAL)
        text(s, 0.6, y, 0.5, 0.5, str(i + 1), size=16, bold=True, align=PP_ALIGN.CENTER,
             anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
        text(s, 1.25, y - 0.04, 5.0, 0.35, head, size=16, bold=True, color=BLUE)
        text(s, 1.25, y + 0.3, 5.1, 0.62, body, size=12.5)
    cats = ["new version landed", "not modified (304)", "not posted yet", "same content",
            "error (retried next run)"]  # fmt: skip
    vals = [d["landed"], d["not_modified"], d["not_published"], d["unchanged"], d["poll_errors"]]
    bar_chart(s, 6.65, 1.45, 6.1, 2.95, cats, [("polls", vals)],
              title=f"{fmt_int(d['polls'])} NYISO polls over {d['stream_days']:.1f} days",
              fmt="#,##0", point_colors=[BLUE, BLUE_LIGHT, BLUE_LIGHT, BLUE_LIGHT, RED],
              vmax=max(vals) * 1.25)  # fmt: skip
    cards = [
        (f"{fmt_int(ST['executions'])}", f"poller runs, {ST['executions_failed']} failed"),
        (f"~{d['lag_min']} min", "median lag of 5-min load behind real time"),
        (f"{ST['volume_sync_events_acked']}/{ST['volume_sync_events_pulled']}",
         "Pub/Sub events acked by the sync job, 0 errors"),
    ]  # fmt: skip
    cw = 1.95
    for i, (big, lab) in enumerate(cards):
        stat(s, 6.65 + i * (cw + 0.12), 4.6, cw, 1.6, big, lab, big_size=24)
    text(s, 6.65, 6.35, 6.1, 0.5,
         "Free Edition only allows availableNow / Once triggers, so the job is scheduled; the "
         "checkpoint makes each run pick up exactly where the last one stopped.",
         size=11, color=GREY)  # fmt: skip
    deck.notes(s,
        f"Here is the stream. Every five minutes, a poller downloads the new NYISO files. Each "
        f"file is named by its content, so a retry never makes a duplicate. Every fifteen "
        f"minutes, Databricks reads only the new files, starting from a checkpoint. In "
        f"{d['stream_days']:.0f} days we ran {fmt_int(ST['executions'])} times with "
        f"{ST['executions_failed']} failures, and the data reached us about {d['lag_min']} "
        f"minutes after real time. Let me show you the pipeline running.")  # fmt: skip


def s_revisions(deck: Deck, d: dict):
    s = deck.slide("edgar", "Never treat a row as final: sources revise, and sources fail")
    bar_chart(s, 0.45, 1.45, 5.6, 3.6,
              ["first seen ahead of time\n(look-ahead price)", "first seen after the fact"],
              [("share revised", [d["la_changed"] * 100, d["after_changed"] * 100])],
              title="NYISO real-time zone prices changed after first sight",
              kind=XL_CHART_TYPE.COLUMN_CLUSTERED, fmt='0.0"%"', vmax=110,
              point_colors=[AMBER, BLUE], gap=80, label_size=14)  # fmt: skip
    text(s, 0.6, 5.2, 5.4, 1.6,
         [[("Look-ahead prices  ", {"bold": True, "color": BLUE}),
           (f"NYISO posts intervals before they happen and rewrites them: "
            f"{pct(d['la_changed'], 0)} change, about {d['la_versions']:.0f} versions each.", {})],
          [("EIA-930  ", {"bold": True, "color": BLUE}),
           (f"{pct(d['eia_revised'] / d['eia_keys'], 0)} of live BA-hours were revised after "
            f"first posting (up to {d['eia_max_rev']} times).", {})]],
         size=12.5, space_after=6)  # fmt: skip
    rx, rw = 6.5, 6.25
    text(s, rx, 1.5, rw, 0.4, "So every table keys on (entity, interval) and MERGEs", size=16,
         bold=True, color=BLUE)  # fmt: skip
    for i, (head, body) in enumerate([
        ("Latest revision wins", "Silver keeps first_seen, last_updated and revision_count; "
                                 "Gold recomputes the last 72 h on every run."),
        ("Re-read, don't trust", "EIA is re-read 48 h back every hour, so late revisions and "
                                 "gaps fill themselves."),
    ]):  # fmt: skip
        y = 1.95 + i * 1.0
        box(s, rx, y, rw, 0.88, fill=CARD)
        text(s, rx + 0.2, y + 0.08, rw - 0.4, 0.35, head, size=14, bold=True)
        text(s, rx + 0.2, y + 0.42, rw - 0.4, 0.45, body, size=12)
    y = 4.1
    box(s, rx, y, rw, 2.7, fill=NAVY)
    text(s, rx + 0.25, y + 0.15, rw - 0.5, 0.35, "INCIDENT  ·  EIA API outage, Nov 26",
         size=12, bold=True, color=AMBER)  # fmt: skip
    text(s, rx + 0.25, y + 0.55, rw - 0.5, 2.1,
         [[("What happened  ", {"bold": True, "color": AMBER}),
           ("EIA's API timed out or returned 504 for most of a day, even for a tiny query.", {})],
          [("What it exposed  ", {"bold": True, "color": AMBER}),
           ("Our retry budget (5 × 60 s) was longer than the 300 s Cloud Run timeout, so runs "
            "were killed instead of failing cleanly.", {})],
          [("Fix  ", {"bold": True, "color": AMBER}),
           ("A deadline bounds every retry; verified live on the next run. When EIA came back, "
            "the 48 h re-read refilled the gap with no manual step.", {})]],
         size=12, color=WHITE, space_after=6)  # fmt: skip
    deck.notes(s,
        f"Our biggest lesson: data is never final. NYISO changes {pct(d['la_changed'], 0)} of "
        f"its early prices later, and EIA also changes old hours. So we always keep the newest "
        f"version of each row, with a MERGE. Sources also break. On November 26, the EIA "
        f"service was down for most of a day. We added a time limit to our retries, and when "
        f"EIA came back, the missing hours filled in by themselves. Now, Lewen.")  # fmt: skip


def s_lakehouse(deck: Deck, d: dict):
    s = deck.slide("lewen", "Lakehouse: Bronze keeps everything, Silver the latest, Gold answers")
    order = ["nyiso_lbmp_5min", "weather_hour", "node_price_hour", "nyiso_load_5min",
             "nyiso_normalized", "nyiso_load_forecast_hour", "eia_ba_hour", "ba_hour",
             "nyiso_dam_lbmp_hour", "eia_normalized", "nyiso_zone_hour"]  # fmt: skip
    order = [t for t in order if t in LAYERS]
    colors = {"bronze": AMBER, "silver": BLUE, "gold": GREEN}
    hist = (f"bronze history ({d['history_sources']} sources)", d["bronze_history_rows"], AMBER)
    bars = [hist] + [(f"{LAYER_OF[t]}.{t}", LAYERS[t], colors[LAYER_OF[t]]) for t in order]
    bars.sort(key=lambda b: -b[1])
    bar_chart(s, 0.45, 1.4, 6.9, 5.5, [b[0] for b in bars],
              [("rows (millions)", [b[1] / 1e6 for b in bars])],
              title="Rows per Delta table (millions)", fmt="#,##0.0",
              point_colors=[b[2] for b in bars], vmax=max(b[1] for b in bars) / 1e6 * 1.18,
              cat_size=10.5)  # fmt: skip
    rx, rw = 7.65, 5.1
    layers = [
        ("BRONZE", AMBER, f"{millions(d['bronze_rows'])} rows", "History and live files exactly "
         "as fetched, every revision kept; Auto Loader with an explicit schema."),
        ("SILVER", BLUE, f"{millions(d['silver_rows'])} rows", "One row per natural key, UTC, "
         "latest revision wins. Batch backfill and the stream MERGE into the same tables."),
        ("GOLD", GREEN, f"{millions(d['gold_rows'])} rows", "BA-hour and zone-hour error, "
         "weather join, p90 error norms, live alerts."),
    ]  # fmt: skip
    for i, (name, c, big, body) in enumerate(layers):
        y = 1.5 + i * 1.32
        box(s, rx, y, rw, 1.2, fill=CARD)
        box(s, rx, y, 0.12, 1.2, fill=c, shape=MSO_SHAPE.RECTANGLE)
        text(s, rx + 0.3, y + 0.1, 1.5, 0.35, name, size=13, bold=True, color=c)
        text(s, rx + 1.7, y + 0.08, rw - 1.9, 0.4, big, size=16, bold=True, align=PP_ALIGN.RIGHT)
        text(s, rx + 0.3, y + 0.5, rw - 0.5, 0.68, body, size=12)
    text(s, rx, 5.55, rw, 1.35,
         [[("Time zones  ", {"bold": True, "color": BLUE}),
           (f"{fmt_int(d['dst_resolved'])} repeated fall-back rows resolved with the EST/EDT "
            "column; keys stored in UTC.", {})],
          [("Duplicates  ", {"bold": True, "color": BLUE}),
           (f"{fmt_int(d['deduped'])} removed on the natural key, across "
            f"{fmt_int(d['history_files'])} history files.", {})]],
         size=12, space_after=5)  # fmt: skip
    deck.notes(s,
        f"Thank you, Edgar. In Databricks we use three layers. Bronze keeps every file as it "
        f"came, about {spoken_m(d['bronze_rows'])} rows. Silver keeps one clean row per key, "
        f"about {spoken_m(d['silver_rows'])} rows. Gold has the answers, like the forecast "
        f"error per hour. The history and the live stream write into the same Silver tables, "
        f"so they always agree. The history load runs in small chunks, so if a run stops, it "
        f"starts again where it stopped. We also handle time zones: when the clocks go back, "
        f"one hour repeats, and we keep both hours.")  # fmt: skip


def s_eda(deck: Deck, d: dict):
    s = deck.slide("lewen", "EDA (1/2): shape, distribution, missing values and outliers")
    labels = ["p1", "p10", "p25", "p50", "p75", "p90", "p99"]
    bar_chart(s, 0.45, 1.4, 6.5, 2.85, labels,
              [("abs % error", [q * 100 for q in d["ape_quantiles"]])],
              title=f"Hourly abs % error over {millions(d['n_profiled'])} BA-hours: a long "
                    "right tail",
              kind=XL_CHART_TYPE.COLUMN_CLUSTERED, fmt='0.0"%"',
              point_colors=[AMBER if lab == "p50" else BLUE for lab in labels],
              vmax=max(d["ape_quantiles"]) * 100 * 1.2, gap=50, label_size=11)  # fmt: skip
    years = [y for y, _, _ in d["blank_years"]]
    bar_chart(s, 0.45, 4.3, 6.5, 2.6, years,
              [("blank demand", [b * 100 for _, b, _ in d["blank_years"]]),
               ("blank forecast", [f * 100 for _, _, f in d["blank_years"]])],
              title="EIA-930: share of blank cells per year", kind=XL_CHART_TYPE.COLUMN_CLUSTERED,
              fmt='0"%"', colors=(BLUE, AMBER), legend=True, labels=False, gap=60,
              vmax=None, value_axis=True)  # fmt: skip
    rx, rw = 7.25, 5.5
    cards = [
        (f"{millions(d['silver_rows'])} rows", f"profiled in {d['silver_tables']} Silver tables, "
                                               f"{years[0]}–{years[-1]}: rows, blanks and "
                                               "duplicates per table and year"),
        (f"{pct(d['ape_p50'])} vs {pct(d['ape_mean'])}", "median vs mean error: the tail pulls the "
                                                         "mean up, so we rank by the median and "
                                                         "the p90"),
        (pct(d["outlier_share"]), f"of BA-hours miss by more than 50% "
                                  f"({fmt_int(d['over_100'])} by more than 100%): reporting "
                                  "errors, excluded as outliers"),
        (f"{len(d['suspects'])} BAs", f"carry a persistent bias over 10% (worst "
                                     f"{d['worst_suspect']} "
                                     f"{signed_pct(d['worst_suspect_bias'])}): flagged "
                                     "dq_suspect, not ranked"),
    ]  # fmt: skip
    for i, (big, lab) in enumerate(cards):
        stat(s, rx, 1.5 + i * 1.36, rw, 1.24, big, lab, big_size=22, big_h=0.45)
    deck.notes(s,
        f"Before we trusted the data, we explored it. The top chart shows the forecast error. "
        f"In a typical hour the error is about {pct(d['ape_p50'], 0)}, but a few hours are much "
        f"worse. So we use the median, not the average. Hours that miss by more than fifty "
        f"percent are reporting errors, so we remove them. And {len(d['suspects'])} operators "
        f"report with a steady bias, so we flag them and do not rank them. The bottom chart "
        f"shows missing values: about {pct(d['blank_demand_mean'], 0)} of the cells are "
        f"empty.")  # fmt: skip


def s_eda_design(deck: Deck, d: dict):
    s = deck.slide("lewen", "EDA (2/2): every surprise changed the design")
    heads = ["Finding", "What we saw", "What we did"]
    widths = [1.75, 4.45, 5.95]
    rows_ = [
        (f"{fmt_int(d['nonpos_hours'])} h", f"of zero or negative demand reported by "
                                           f"{d['nonpos_ba']}",
         "The outlier rule and the dq_suspect flag: the BA stays in the data, out of the "
         "ranking"),
        (pct(d["blank_demand_mean"], 0), "of EIA demand and forecast cells blank, every year",
         "A blank hour has no error and is left out of every metric; coverage per year is a "
         "Data check"),
        (pct(d["la_changed"], 0), "of look-ahead real-time prices rewritten after first sight",
         "Key on (entity, interval), MERGE the latest version, keep every sighting in Bronze"),
        (f"{d['cong_slope']:.3f}", "slope of LBMP − losses on congestion: the sign is reversed",
         "Components kept as published and documented; Q3 uses the total LBMP"),
        (f"r = {d['isd_corr']:.3f}", f"station vs ERA5 temperature, yet {d['isd_mad']:.1f} °F "
                                     "apart on average",
         "Q2 measures the forecast against ERA5 (grid vs grid); stations only set the regime"),
        (f"{d['cross_median']:.2f}%", f"median gap, EIA's NYIS vs the sum of NYISO's zones "
                                      f"({fmt_int(d['cross_hours'])} h)",
         "The cross-source join is safe; New York detail comes from NYISO's zones"),
        (f"{d['dst_fall_days']} days", "fall-back days, each with a repeated 1 AM hour",
         "The EST/EDT column resolves the repeat; keys in UTC; every fall-back day has 25 hours"),
    ]  # fmt: skip
    x0, y = 0.6, 1.5
    x = x0
    for h, w in zip(heads, widths, strict=True):
        text(s, x + 0.1, y, w - 0.1, 0.32, h.upper(), size=10.5, bold=True, color=BLUE)
        x += w
    y += 0.36
    for i, row in enumerate(rows_):
        rh = 0.66
        box(s, x0, y, sum(widths), rh, fill=CARD if i % 2 == 0 else WHITE, line=ICE)
        x = x0
        for j, (cell, w) in enumerate(zip(row, widths, strict=True)):
            text(s, x + 0.1, y, w - 0.16, rh, cell, size=15 if j == 0 else 11.5, bold=j == 0,
                 color=BLUE if j == 0 else NAVY, anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
            x += w
        y += rh + 0.04
    deck.notes(s,
        "Each surprise changed our design. Prices change after they are published, so we "
        "MERGE the newest version. NYISO's congestion sign is reversed, so we use the total "
        "price. Station and grid temperatures differ a little, so we compare the forecast with "
        "grid data, like with like. And EIA and NYISO agree on New York's demand, so we can "
        "join them safely. Now Wenyu will show the warehouse.")  # fmt: skip


def s_model(deck: Deck, d: dict):
    s = deck.slide("wenyu", "Star schema: one fact per question, at a grain we can defend")
    fr = d["fact_rows"]
    col_y = [1.55, 2.62, 3.69, 4.76]
    h = 0.95
    dims_l = [
        ("DIM_BA", f"{fr['DW.DIM_BA']} versions · region, time zone, forecast flag", True),
        ("BRIDGE_BA_WEATHER", f"{fr['DW.BRIDGE_BA_WEATHER']} weights · Census population", True),
        ("DIM_WEATHER_POINT", f"{fr['DW.DIM_WEATHER_POINT']} points · lat, lon, city", False),
        ("DIM_TEMP_REGIME", f"{fr['DW.DIM_TEMP_REGIME']} bands for “similar weather”", False),
    ]
    dims_r = [
        ("DIM_DATE", f"{fmt_int(fr['DW.DIM_DATE'])} days · season, weekday, holiday", False),
        ("DIM_HOUR", "24 local hours · peak flag, daypart", False),
        ("DIM_NYISO_ZONE", f"{fr['DW.DIM_NYISO_ZONE']} versions · PTID, name", True),
        ("DIM_PRICE_NODE", f"{fr['DW.DIM_PRICE_NODE']} versions · zone and generator nodes",
         True),
    ]  # fmt: skip
    facts = [
        ("FACT_BA_HOUR", f"1 BA × 1 hour · {millions(fr['DW.FACT_BA_HOUR'])}",
         "demand, forecast, error %, temperature actual / forecast / ERA5", "Q1 · Q2"),
        ("FACT_NYISO_ZONE_HOUR", f"1 zone × 1 hour · {millions(fr['DW.FACT_NYISO_ZONE_HOUR'])}",
         "load, DA forecast, DA and RT price, RT − DA gap", "Q1 · Q3"),
        ("FACT_NODE_PRICE_HOUR", f"1 node × 1 hour · {millions(fr['DW.FACT_NODE_PRICE_HOUR'])}",
         "RT price, congestion and losses (mean of 5-min)", "Q3"),
        ("FACT_LIVE_ALERT", f"1 entity × 1 flagged hour · + BA_ERROR_NORM "
                            f"{fmt_int(fr['DW.BA_ERROR_NORM'])}",
         "error, p90 norm, ratio, first alerted", "Q4"),
    ]  # fmt: skip
    for x, dims in ((0.6, dims_l), (9.38, dims_r)):
        for (name, desc, scd2), y in zip(dims, col_y, strict=True):
            box(s, x, y, 3.35, h, fill=CARD)
            text(s, x + 0.2, y + 0.1, 2.4, 0.4, name, size=14, bold=True)
            text(s, x + 0.2, y + 0.45, 3.05, 0.5, desc, size=11.5, color=GREY)
            if scd2:
                box(s, x + 2.55, y + 0.12, 0.65, 0.3, fill=AMBER)
                text(s, x + 2.55, y + 0.12, 0.65, 0.3, "SCD2", size=11, bold=True,
                     align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
    for (name, grain, measures, q), y in zip(facts, col_y, strict=True):
        box(s, 4.3, y, 4.73, h, fill=NAVY)
        text(s, 4.5, y + 0.08, 3.3, 0.4, name, size=15, bold=True, color=WHITE)
        text(s, 7.75, y + 0.08, 1.1, 0.4, q, size=13, bold=True, color=AMBER, align=PP_ALIGN.RIGHT)
        text(s, 4.5, y + 0.4, 4.4, 0.3, grain, size=11.5, bold=True, color=ICE)
        text(s, 4.5, y + 0.65, 4.4, 0.3, measures, size=11, color=WHITE)
    text(s, 0.6, 5.95, 12.1, 0.95,
         [[("Grain  ", {"bold": True, "color": BLUE}),
           ("BA × hour is the finest grain at which EIA-930 publishes both demand and the "
            "day-ahead forecast, and weather joins at the hour. Price nodes are kept per hour "
            "(mean of 5-min) because the error they explain is hourly.", {})],
          [("Joins  ", {"bold": True, "color": BLUE}),
           ("Facts carry surrogate keys to the SCD2 version valid at that hour, plus the natural "
            "keys; unknown members have SK = −1.", {})]],
         size=13, space_after=4)  # fmt: skip
    deck.notes(s,
        f"Thank you, Lewen. In Snowflake we built a star schema. The main fact table has one "
        f"row per operator per hour, about {spoken_m(d['fact_rows']['DW.FACT_BA_HOUR'])} rows. "
        f"We chose this grain because EIA gives demand and the forecast by the hour, and "
        f"weather also joins by the hour. Around the facts are the dimensions: date, hour, "
        f"weather and operator. Some of them keep their history with SCD2.")  # fmt: skip


def s_scd2(deck: Deck, d: dict):
    s = deck.slide("wenyu", "OLTP → OLAP: Cloud SQL holds the reference data, with history")
    text(s, 0.6, 1.5, 5.9, 0.4, "Normalized reference schema in Cloud SQL (PostgreSQL)", size=16,
         bold=True, color=BLUE)  # fmt: skip
    for i, (head, body) in enumerate([
        ("Source of truth", "BAs, NYISO zones and price nodes, weather points and BA ↔ weather "
                            "weights, each with valid_from / valid_to / is_current."),
        ("Load = compare, then close and insert", "A changed row closes the current version and "
                                                  "opens a new one; an unchanged row is left "
                                                  "alone."),
        ("Re-runnable", "Loading the same reference files again changed nothing: 0 inserted, 0 "
                        "closed, every row unchanged (docs/evidence/cloudsql)."),
        ("Checked", "One current version per key; every forecasting BA has weights that sum to "
                    "1 at every change."),
    ]):  # fmt: skip
        y = 1.98 + i * 1.12
        box(s, 0.6, y, 5.9, 1.0, fill=CARD)
        text(s, 0.8, y + 0.08, 5.5, 0.35, head, size=14, bold=True)
        text(s, 0.8, y + 0.42, 5.55, 0.58, body, size=12)
    rx, rw = 6.85, 5.9
    text(s, rx, 1.5, rw, 0.4, "History that really changed", size=16, bold=True, color=BLUE)
    stat(s, rx, 1.98, 2.85, 1.55, str(d["retired_bas"]),
         "BAs retired 2015–2026 (e.g. OVEC 2018, WACM / WAUW 2026): closed versions, history "
         "kept", big_size=30)  # fmt: skip
    stat(s, rx + 3.05, 1.98, 2.85, 1.55, str(d["nodes_new"]),
         f"price nodes first appeared since our node history starts (2024); "
         f"{d['nodes_closed']} retired",
         big_size=30)  # fmt: skip
    box(s, rx, 3.7, rw, 1.1, fill=NAVY)
    names = ", ".join(n.replace("_", " ").strip() for n in d["newest_nodes"][:3])
    text(s, rx + 0.25, 3.8, rw - 0.5, 0.95,
         [[(f"Seen live, {d['newest_node_date']}  ", {"bold": True, "color": AMBER}),
           (f"new offshore-wind price nodes ({names}) appeared in the NYISO feed. The stream "
            f"opened their first SCD2 version the same day.", {"color": WHITE})]],
         size=12.5)  # fmt: skip
    text(s, rx, 5.05, rw, 1.5,
         [[("Why it matters  ", {"bold": True, "color": BLUE}),
           ("A retired operator's hours keep the region and name they had at the time. "
            "IS_LATEST still labels them, so a 2017 chart does not silently change when an "
            "operator merges in 2026.", {})]],
         size=12.5)  # fmt: skip
    deck.notes(s,
        f"The reference data lives in Cloud SQL, in normalized tables. When something changes, "
        f"we close the old version and add a new one. That is SCD2. This history is real: "
        f"{d['retired_bas']} operators retired since 2015, and new offshore wind price nodes "
        f"appeared on {d['newest_node_spoken']}. Old facts still point to the old version, so "
        f"old charts do not change. And loading the same file twice changes nothing.")  # fmt: skip


def s_queries(deck: Deck, d: dict):
    s = deck.slide("wenyu", "Queries: cross-source joins and windows, answered in about a second")
    sql = (
        "WITH sys AS (                        -- EIA-930: the NYISO system, per UTC hour\n"
        "  SELECT HOUR_START_UTC, ABS_PCT_ERROR AS SYS_APE\n"
        "  FROM DW.FACT_BA_HOUR WHERE BA_CODE = 'NYIS' AND NOT IS_OUTLIER),\n"
        "zone AS (                            -- NYISO: 11 load zones, per UTC hour\n"
        "  SELECT f.ZONE, f.HOUR_START_UTC, f.ABS_PCT_ERROR\n"
        "  FROM DW.FACT_NYISO_ZONE_HOUR f JOIN DW.DIM_DATE d ON d.DATE_KEY = f.DATE_KEY\n"
        "  WHERE d.DATE BETWEEN :start_date AND :end_date AND f.ABS_PCT_ERROR <= 0.5),\n"
        "per_zone AS (\n"
        "  SELECT z.ZONE, AVG(z.ABS_PCT_ERROR) AS MAPE, AVG(s.SYS_APE) AS SYSTEM_MAPE,\n"
        "         PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY z.ABS_PCT_ERROR) AS P90_APE\n"
        "  FROM zone z JOIN sys s ON s.HOUR_START_UTC = z.HOUR_START_UTC  -- cross-source\n"
        "  GROUP BY z.ZONE)\n"
        "SELECT ZONE, MAPE, P90_APE, MAPE / SYSTEM_MAPE AS RATIO_TO_SYSTEM,\n"
        "       RANK() OVER (ORDER BY MAPE DESC) AS RANK_MAPE        -- window\n"
        "FROM per_zone;"
    )
    box(s, 0.6, 1.5, 7.55, 4.0, fill=CARD, line=ICE)
    tb = text(s, 0.78, 1.65, 7.25, 3.75, sql.split("\n"), size=11.5)
    for p in tb.text_frame.paragraphs:
        for r in p.runs:
            r.font.name = "Consolas"
            if "--" in r.text:
                r.font.color.rgb = NAVY
    text(s, 0.6, 5.65, 7.55, 0.75,
         f"Simplified from app/sql/q1_ny_zones.sql ({d['q_sql_lines']} lines, with a zone-sum "
         f"cross-check). All {d['n_queries']} app queries are SQL files with a header: grain, "
         "binds, why the result is correct; every page shows the SQL it ran.",
         size=11, color=GREY)  # fmt: skip
    rx, rw = 8.45, 4.3
    stat(s, rx, 1.5, rw, 1.5, f"{d['q_median']:.2f} s · {d['q_max']:.2f} s",
         f"median and slowest of the {d['n_queries']} app queries on an XSMALL warehouse",
         big_size=24, big_h=0.5)  # fmt: skip
    text(s, rx, 3.15, rw, 0.35, "Why they are fast", size=14, bold=True, color=BLUE)
    perf = [
        f"Gold pre-aggregates {millions(LAYERS['nyiso_lbmp_5min'])} 5-min prices to "
        f"{millions(LAYERS['node_price_hour'])} node-hours: the warehouse scans hours.",
        "The 5-min price table is partitioned by month; MERGE prunes to the live window.",
        "Exports and loads carry only changed rows, not whole tables.",
        "XSMALL with AUTO_SUSPEND = 60 s; the app caches results (1 h, 2 min live).",
    ]
    text(s, rx, 3.5, rw, 3.4, [[("·  ", {"bold": True, "color": AMBER}), (p, {})] for p in perf],
         size=11.5, space_after=6)  # fmt: skip
    deck.notes(s,
        f"Here is one of our queries. It joins New York zone data with EIA's system data on "
        f"the same hour. Then it groups by zone and ranks the zones with a window function. We "
        f"have {d['n_queries']} queries like this, and the app shows the SQL of each one. They "
        f"are fast: the median query takes {d['q_median']:.1f} seconds, because Gold already "
        f"turns five-minute prices into hours, and the big price table is partitioned by "
        f"month.")  # fmt: skip


def s_proof(deck: Deck, d: dict):
    gaps = d["recon_failed"] + d["num_failed"] + d["key_checks"] - d["key_passed"]
    # the title must match the cards: only claim "all passing" when every check passed
    title = "all passing" if gaps == 0 else "every gap explained"
    s = deck.slide("wenyu", f"Prove the numbers: three independent checks, {title}")
    checks = [
        (f"{d['recon_checks'] - d['recon_failed']}/{d['recon_checks']}", "Reconciliation",
         "Every Gold export manifest (rows, key range, column sums) vs Snowflake after MERGE, "
         "revised rows included."),
        (f"{d['num_cmp'] - d['num_failed']}/{d['num_cmp']}", "Two engines, same answers",
         "Q1–Q4 recomputed with independent Spark SQL on Databricks Gold vs the app's SQL on "
         "the Snowflake star; 1e-9 tolerance."),
        (f"{d['key_passed']}/{d['key_checks']}", "Keys and SCD2 joins",
         "No duplicate keys, one current version per BA, no fact on a version not valid at "
         "its hour."),
    ]  # fmt: skip
    cw = 3.95
    for i, (big, head, body) in enumerate(checks):
        x = 0.6 + i * (cw + 0.12)
        box(s, x, 1.5, cw, 2.3, fill=NAVY)
        text(s, x + 0.25, 1.6, cw - 0.5, 0.75, big, size=36, bold=True, color=AMBER)
        text(s, x + 0.25, 2.35, cw - 0.5, 0.4, head, size=15, bold=True, color=WHITE)
        text(s, x + 0.25, 2.75, cw - 0.5, 1.0, body, size=11.5, color=ICE)
    text(s, 0.6, 4.0, 6.3, 0.4, "What the checks caught (each now has a fix and a guard)",
         size=15, bold=True, color=BLUE)  # fmt: skip
    bugs = [
        "A mid-hour Gold window created 2,282 duplicate keys.",
        "A real-time filter read 5 minutes past the window and made partial hours.",
        "Alerts cleared in Gold stayed in Snowflake: deletes now cover the whole alert window.",
        "A PRIMARY KEY made LOCAL_HOUR NOT NULL and rejected the norm's fallback rows.",
    ]
    for i, b in enumerate(bugs):
        y = 4.45 + i * 0.6
        box(s, 0.6, y, 0.4, 0.4, fill=RED, shape=MSO_SHAPE.OVAL)
        text(s, 0.6, y, 0.4, 0.4, str(i + 1), size=13, bold=True, color=WHITE,
             align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
        text(s, 1.15, y - 0.02, 5.8, 0.5, b, size=12.5, anchor=MSO_ANCHOR.MIDDLE)
    stat(s, 7.3, 4.05, 5.45, 1.35, f"{millions(d['loaded'])} → {millions(d['merged'])}",
         f"BA-hour rows loaded vs rows changed by MERGE over {d['load_runs']} runs: unchanged "
         "re-deliveries are not rewritten (idempotent loads)", big_size=24, big_h=0.5)  # fmt: skip
    text(s, 7.3, 5.6, 5.45, 1.25,
         [[("Re-run it  ", {"bold": True, "color": BLUE}),
           ("tools/reconcile.py and tools/check_numbers.py write their results to "
            "docs/evidence/; the app's Data checks page runs the key checks live.", {})]],
         size=12)  # fmt: skip
    why = ""
    if d["recon_failed"]:
        why += (f"The {d['recon_failed']} reconciliation checks that fail compare an older "
                "run's export with hours that later runs revised or added after it; those "
                "range checks are exact only for a full export. ")  # fmt: skip
    if d["num_failed"]:
        why += ("The results that differ come from one alert hour that Snowflake still "
                "holds after EIA revised that hour, out of more than a thousand flagged "
                "hours. ")  # fmt: skip
    deck.notes(s,
        f"How do we know the numbers are right? We check them three ways. First, we compare "
        f"row counts and totals between Databricks and Snowflake: "
        f"{d['recon_checks'] - d['recon_failed']} of {d['recon_checks']} checks pass. Second, "
        f"we compute every answer twice, in two different systems: "
        f"{d['num_cmp'] - d['num_failed']} of {d['num_cmp']} results match. Third, we check "
        f"the keys: {d['key_passed']} of {d['key_checks']} pass. {why}These checks found four "
        f"real bugs, and we fixed them. Now Xuefei will show the findings.")  # fmt: skip


def s_q1(deck: Deck, d: dict):
    s = deck.slide("xuefei", "Q1: small operators and extreme weather miss most")
    sel = d["worst5"] + [r for r in d["isos"] if r not in d["worst5"]]
    cats = [r["BA_CODE"] for r in sel]
    vals = [num(r["MEDIAN_APE"]) * 100 for r in sel]
    colors = [AMBER if r in d["worst5"] else BLUE for r in sel]
    bar_chart(s, 0.45, 1.4, 5.0, 4.6, cats, [("median abs % error", vals)],
              title="Median abs % error: 5 worst BAs vs the big ISOs", point_colors=colors,
              vmax=max(vals) * 1.2, label_size=11)  # fmt: skip
    seasons = ["winter", "spring", "summer", "fall"]
    line_chart(s, 5.65, 1.4, 7.1, 4.6, [r.replace("F", " °F") for r in REGIME_ORDER],
               [(se, [d["regime"].get((r, se), None) for r in REGIME_ORDER]) for se in seasons],
               title="Median abs % error by actual temperature, per season",
               colors=[BLUE, GREEN, AMBER, RED], fmt="0.0%", vmin=0.02)  # fmt: skip
    sm_lab, sm_v = d["summer_min"]
    wm_lab, wm_v = d["winter_min"]
    hours = d["worst_hours"]
    finds = [
        ("Size", f"Big ISOs miss {pct(min(num(r['MEDIAN_APE']) for r in d['isos']))}–"
                 f"{pct(max(num(r['MEDIAN_APE']) for r in d['isos']))}; "
                 f"{d['worst5'][0]['BA_CODE']} {pct(num(d['worst5'][0]['MEDIAN_APE']))}."),
        ("Weather", f"Summer ≥ 90 °F {pct(d['summer_hot'])} vs {pct(sm_v)} at "
                    f"{sm_lab.replace('F', ' °F')}; winter < 20 °F {pct(d['winter_cold'])} vs "
                    f"{pct(wm_v)}."),
        ("Hour", f"Worst hour: summer {hour_label(hours['summer'][0])}, winter "
                 f"{hour_label(hours['winter'][0])} local (the afternoon ramp)."),
    ]  # fmt: skip
    cw = 3.95
    for i, (head, body) in enumerate(finds):
        x = 0.6 + i * (cw + 0.12)
        box(s, x, 6.1, cw, 0.82, fill=CARD)
        text(s, x + 0.15, 6.12, 0.95, 0.78, head, size=13, bold=True, color=BLUE,
             anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
        text(s, x + 1.05, 6.12, cw - 1.15, 0.78, body, size=11, anchor=MSO_ANCHOR.MIDDLE)
    deck.notes(s,
        f"Thank you, Wenyu. Question one: where and when do forecasts miss? On the left, the "
        f"big markets miss by only {pct(min(num(r['MEDIAN_APE']) for r in d['isos']), 0)} to "
        f"{pct(max(num(r['MEDIAN_APE']) for r in d['isos']), 0)}, but small operators like "
        f"{d['worst5'][0]['BA_CODE']} miss by {pct(num(d['worst5'][0]['MEDIAN_APE']), 0)}. On "
        f"the right, mild weather is the easiest. Very hot and very cold hours miss more. The "
        f"worst time of day is the late afternoon.")  # fmt: skip


def s_q2(deck: Deck, d: dict):
    s = deck.slide(
        "xuefei", "Q2: the weather forecast's miss drives the tail, not the typical hour"
    )
    cats = [b["BIN_LABEL"].replace("F", " °F") for b in d["bins"]]
    bar_chart(s, 0.45, 1.4, 7.0, 4.3, cats,
              [("mean abs % error", [num(b["MEAN_APE"]) * 100 for b in d["bins"]]),
               ("p90 abs % error", [num(b["P90_APE"]) * 100 for b in d["bins"]])],
              title="Load-forecast error by size of the temperature-forecast miss",
              kind=XL_CHART_TYPE.COLUMN_CLUSTERED, colors=(BLUE, AMBER), legend=True,
              gap=70, vmax=max(num(b["P90_APE"]) for b in d["bins"]) * 100 * 1.2,
              label_size=10)  # fmt: skip
    text(s, 0.6, 5.85, 6.8, 1.0,
         "Temperature-forecast miss = GFS day-ahead forecast − ERA5 actual, population-weighted "
         "over each operator's weather points; hours that have both series (from 2023-07).",
         size=11, color=GREY)  # fmt: skip
    rx, rw = 7.75, 5.0
    first, last = d["bins"][0], d["bins"][-1]
    stat(s, rx, 1.5, rw, 1.45, f"{d['bin_lift']:.2f}×",
         f"mean load error when the temperature forecast misses by {last['BIN_LABEL']} vs "
         f"{first['BIN_LABEL']} ({pct(num(last['MEAN_APE']))} vs "
         f"{pct(num(first['MEAN_APE']))})".replace("F", " °F"), big_size=30)  # fmt: skip
    stat(s, rx, 3.1, rw, 1.45, f"R² ≈ {pct(d['r2_median'])}",
         f"median per operator, |load miss| on |temperature miss| (highest "
         f"{d['r2_max_ba']} {pct(d['r2_max'])}): little of an ordinary hour is the weather "
         "forecast's fault", big_size=30)  # fmt: skip
    top = ", ".join(f"{r['BA_CODE']} {num(r['TEMP_ERR_LIFT']):.2f}" for r in d["miss_top"])
    stat(s, rx, 4.7, rw, 1.7, pct(d["miss_share_up"], 0),
         f"of operators have larger temperature misses in their miss hours (median lift "
         f"{d['miss_lift_median']:.2f}); strongest: {top}", big_size=30)  # fmt: skip
    deck.notes(s,
        f"Question two: why? We compare the weather forecast with the real temperature. When "
        f"the temperature forecast is off by {spoken_band(d['bins'][-1]['BIN_LABEL'])}, the "
        f"demand forecast misses {d['bin_lift']:.1f} times as much. But in a normal hour, "
        f"weather explains very little. So a bad weather forecast is a warning sign for a big "
        f"miss.")  # fmt: skip


def s_q3(deck: Deck, d: dict):
    s = deck.slide("xuefei", "Q3: in New York, a miss hour costs about 7× a normal hour")
    cr = d["cost_rows"]
    cats = [ZONE_NAMES.get(r["ZONE_NAME"], r["ZONE_NAME"]) for r in cr]
    bar_chart(s, 0.45, 1.4, 7.1, 5.5, cats,
              [("miss hours", [num(r["COST_PER_MISS_HOUR"]) for r in cr]),
               ("normal hours", [num(r["COST_PER_NORMAL_HOUR"]) for r in cr])],
              title="Cost proxy per hour, $ (|error MW| × |RT − DA price gap|)", fmt="$#,##0",
              colors=(AMBER, BLUE_LIGHT), legend=True, gap=40, label_size=9.5,
              vmax=num(cr[0]["COST_PER_MISS_HOUR"]) * 1.2)  # fmt: skip
    rx, rw = 7.85, 4.9
    ratio = d["nyc_cost_miss"] / d["nyc_cost_normal"]
    stat(s, rx, 1.5, rw, 1.5, money(d["nyc_gap_miss"]),
         f"New York City: real-time minus day-ahead price in miss hours, $/MWh (normal hours "
         f"{money(d['nyc_gap_normal'])})", big_size=30)  # fmt: skip
    stat(s, rx, 3.15, rw, 1.5, f"${d['nyc_cost_miss']:,.0f}",
         f"cost proxy per NYC miss hour vs ${d['nyc_cost_normal']:,.0f} per normal hour "
         f"({ratio:.1f}×)", big_size=30)  # fmt: skip
    stat(s, rx, 4.8, rw, 1.5, pct(d["miss_cost_share"], 0),
         f"of the cost proxy falls in miss hours, which are only {pct(d['miss_hour_share'], 0)} "
         "of zone-hours", big_size=30)  # fmt: skip
    text(s, rx, 6.4, rw, 0.5, "An indicator, not a settlement: no bids or positions.", size=11,
         color=GREY)  # fmt: skip
    deck.notes(s,
        f"Question three: what does a miss cost? In New York City, a miss hour costs about "
        f"{d['nyc_cost_miss'] / d['nyc_cost_normal']:.0f} times as much as a normal hour, "
        f"because real-time prices are higher. Miss hours are only "
        f"{pct(d['miss_hour_share'], 0)} of the hours, but they carry "
        f"{pct(d['miss_cost_share'], 0)} of the cost.")  # fmt: skip


def s_q4(deck: Deck, d: dict):
    s = deck.slide("xuefei", "Q4: a live panel that knows each operator's normal")
    picture_or_placeholder(s, "q4_live.png", 0.6, 1.5, 7.4, 4.75, "Q4 live panel")
    text(s, 0.6, 6.35, 7.4, 0.5,
         "The Streamlit app on the Snowflake star; it refreshes every 5 minutes while open.",
         size=11, color=GREY)  # fmt: skip
    rx, rw = 8.3, 4.45
    box(s, rx, 1.5, rw, 2.25, fill=CARD)
    text(s, rx + 0.2, 1.58, rw - 0.4, 0.35, "Two tiers, one rule", size=14, bold=True,
         color=BLUE)  # fmt: skip
    text(s, rx + 0.2, 1.95, rw - 0.4, 1.8,
         [[("Elevated  ", {"bold": True, "color": AMBER}),
           ("error above the p90 norm for the same month and local hour (all weather: live "
            "hours have no temperature yet).", {})],
          [("Alert  ", {"bold": True, "color": RED}),
           ("1.5× that norm or more.", {})],
          [(f"In the exported live window: {d['live_alert']} alerts and {d['live_elevated']} "
            f"elevated of {fmt_int(d['live_rows'])} entity-hours.", {"color": GREY})]],
         size=12, space_after=5)  # fmt: skip
    box(s, rx, 3.9, rw, 2.95, fill=NAVY)
    text(s, rx + 0.2, 4.0, rw - 0.4, 0.35, "Claude over MCP", size=14, bold=True, color=AMBER)
    text(s, rx + 0.2, 4.4, rw - 0.4, 2.4,
         ["Six read-only tools on the warehouse: top misses, BA profile, live alerts, metric "
          "definitions and one guarded SELECT.",
          [("Guards  ", {"bold": True, "color": AMBER}),
           ("read-only role · a parser that allows one SELECT on DW / OPS · a row limit.", {})],
          [("Ask  ", {"bold": True, "color": AMBER}),
           ("“Which balancing authorities or NYISO zones raised live alerts in the last 24 "
            "hours, and how far above their norm were they?”", {"italic": True})]],
         size=12, color=WHITE, space_after=6)  # fmt: skip
    deck.notes(s,
        "Question four: can we see a miss live? We built a live panel that compares live "
        "demand with the forecast for every operator and New York zone, and we connected "
        "Claude to the warehouse. Let me show you.")  # fmt: skip


def s_conclusions(deck: Deck, d: dict):
    s = deck.slide("xuefei", "Conclusions: what the answers change", dark=True)
    text(s, 0.8, 0.55, 11.6, 0.8, "Conclusions: what the answers change", size=32, bold=True,
         color=WHITE)  # fmt: skip
    w0, z0 = d["worst5"][0], d["nyz"][0]
    ratio = d["nyc_cost_miss"] / d["nyc_cost_normal"]
    rows_ = [
        ("Q1  Where & when",
         f"Small operators ({w0['BA_CODE']} {pct(num(w0['MEDIAN_APE']))}), temperature extremes "
         f"and the afternoon ramp miss most; NY zones miss up to "
         f"{num(z0['RATIO_TO_SYSTEM']):.1f}× the system.",
         "Hold extra reserve there: small BAs, hot summer and cold winter afternoons. Forecast "
         "and alert per zone."),
        ("Q2  Why",
         f"A big temperature-forecast miss raises load error {d['bin_lift']:.2f}×, yet explains "
         f"little of an ordinary hour (median R² {pct(d['r2_median'])}).",
         "Treat a large weather-forecast miss as an early warning for the tail."),
        ("Q3  Cost",
         f"In NYC a miss hour costs ~{ratio:.0f}× a normal hour; {pct(d['miss_hour_share'], 0)} "
         f"of zone-hours carry {pct(d['miss_cost_share'], 0)} of the cost.",
         "A better forecast pays most in NYC and Long Island miss hours."),
        ("Q4  Now",
         f"The panel flags hours beyond each operator's own norm; data arrives ~{d['lag_min']} min "
         f"(NYISO) and ~{d['eia_lag_min']} min (EIA) after real time.",
         "Planners see an unusual miss while the day is running; Claude explains it."),
    ]  # fmt: skip
    for i, (q, ans, change) in enumerate(rows_):
        y = 1.55 + i * 1.12
        box(s, 0.8, y, 11.75, 1.0, fill=NAVY_CARD, line=NAVY_LINE)
        text(s, 1.0, y, 2.2, 1.0, q, size=15, bold=True, color=AMBER, anchor=MSO_ANCHOR.MIDDLE)
        text(s, 3.2, y, 5.1, 1.0, ans, size=12, color=WHITE, anchor=MSO_ANCHOR.MIDDLE)
        text(s, 8.5, y, 3.9, 1.0, [[("So  ", {"bold": True, "color": AMBER}), (change, {})]],
             size=12, color=ICE, anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
    text(s, 0.8, 6.05, 8.9, 0.4,
         "How we built it: never trust a first sighting · design for failure · prove the "
         "numbers twice · let the platform shape the design", size=11.5,
         color=ICE)  # fmt: skip
    text(s, 9.5, 5.98, 3.05, 0.6, "Thank you!", size=26, bold=True, color=AMBER,
         align=PP_ALIGN.RIGHT)  # fmt: skip
    text(s, 0.8, 6.5, 11.8, 0.4,
         f"Everything re-deploys from the repo (scripts, DDL, jobs, {N_TESTS} tests). Evidence "
         "of every number: docs/evidence/.", size=11, color=GREY)  # fmt: skip
    deck.notes(s,
        f"To conclude. Where and when: small operators, extreme weather and late afternoons "
        f"miss most, so planners should keep extra reserve there. Why: a big weather forecast "
        f"error is an early warning. Cost: in New York City, a miss hour costs about "
        f"{ratio:.0f} times a normal hour, so better forecasts pay most there. And now: our "
        f"panel shows unusual misses while the day is still running. Thank you. We are happy "
        f"to take questions.")  # fmt: skip


def a_lessons(deck: Deck, d: dict):
    s = deck.slide(None, "Engineering lessons", appendix=True)
    lessons = [
        ("Never trust a first sighting", "Key on (entity, interval) and MERGE; keep every "
                                         "version in Bronze."),
        ("Design for the source failing", "Deadlines inside timeouts, idempotent names, "
                                          "re-reads that heal gaps."),
        ("Prove it twice", "A second engine and a reconciliation caught bugs that tests did "
                           "not."),
        ("Let the platform shape the design", "availableNow on a schedule, a sync job for the "
                                              "Volume, free tiers only."),
    ]  # fmt: skip
    for i, (head, body) in enumerate(lessons):
        x, y = 0.6 + (i % 2) * 6.15, 1.6 + (i // 2) * 2.3
        box(s, x, y, 6.0, 2.1, fill=CARD)
        text(s, x + 0.25, y + 0.2, 5.5, 0.5, head, size=20, bold=True, color=BLUE)
        text(s, x + 0.25, y + 0.85, 5.5, 1.1, body, size=14)
    text(s, 0.6, 6.3, 12.1, 0.5,
         "Next: live NWS observations in the panel · the full ~1 B-row nodal price history · "
         "alerts pushed to operators through Pub/Sub", size=12, color=GREY)  # fmt: skip
    deck.notes(s, "Backup: engineering lessons and next steps.")


def clip_seconds(path: Path, default: float) -> float:
    """Length of a video in seconds (ffprobe), or `default` when there is no video or no ffprobe."""
    exe = shutil.which("ffprobe")
    if not (exe and path.exists()):
        return default
    out = subprocess.run([exe, "-v", "error", "-show_entries", "format=duration", "-of",
                          "csv=p=0", str(path)], capture_output=True, text=True)  # fmt: skip
    try:
        return float(out.stdout.strip())
    except ValueError:
        return default


def poster_for(path: Path, label: str) -> Path:
    """First-second frame of the video as its poster (ffmpeg), else a plain navy card."""
    poster = path.with_suffix(".poster.png")
    exe = shutil.which("ffmpeg")
    stale = not poster.exists() or poster.stat().st_mtime < path.stat().st_mtime
    if exe and stale:
        subprocess.run([exe, "-y", "-v", "error", "-ss", "1", "-i", str(path), "-frames:v", "1",
                        str(poster)], check=False)  # fmt: skip
    if not poster.exists():
        from PIL import Image, ImageDraw

        im = Image.new("RGB", (1600, 900), (0x12, 0x24, 0x38))
        ImageDraw.Draw(im).text((80, 430), f"{label}  (click to play)", fill=(255, 255, 255))
        im.save(poster)
    return poster


def demo_slide(deck: Deck, key: str, speaker: str, heading: str, shots: list) -> None:
    """A full-slide demo video; `shots` = (start, end, what the video shows, what to say)."""
    fname, planned = DEMO_CLIPS[key]
    path = DEMOS / fname
    s = deck.slide(speaker, heading)
    if path.exists():
        s.shapes.add_movie(str(path), 0, 0, deck.prs.slide_width, deck.prs.slide_height,
                           poster_frame_image=str(poster_for(path, heading)),
                           mime_type="video/mp4")  # fmt: skip
        seconds = clip_seconds(path, planned)
    else:
        seconds = planned
        box(s, 0.6, 1.5, 12.15, 5.35, fill=CARD, line=BLUE, dash=True)
        text(s, 0.9, 1.65, 11.6, 0.45,
             f"Demo video not recorded yet: a silent screen recording of about {planned} s at "
             f"data/deck/demos/{fname} (16:9, e.g. 2560×1440; browser full screen)", size=14,
             bold=True, color=BLUE)  # fmt: skip
        text(s, 0.9, 2.3, 11.6, 4.4,
             [[(f"{a}–{b}   ", {"bold": True, "color": AMBER}), (what, {})]
              for a, b, what, _ in shots],
             size=15, space_after=10)  # fmt: skip
    voice = " ".join(f"[{a}–{b} · {what}] {say}" for a, b, what, say in shots)
    deck.notes(s, voice, seconds=seconds)


def s_demo_pipeline(deck: Deck, d: dict):
    """Real cloud consoles first (they are real services), then the app's Pipeline status page,
    which shows every stage's newest activity on one screen (end to end, right now)."""
    demo_slide(deck, "pipeline", "edgar", "Live demo: the pipeline running", [
        ("0:00", "0:15", "GCP Cloud Run → the NYISO poller → Executions, then Databricks → "
                         "gridwatch-stream → Runs (content area only, no page header)",
         "These are the real cloud services. The poller runs every five minutes, and "
         "Databricks processes the new files every fifteen minutes."),
        ("0:15", "0:45", "GridWatch app → Pipeline status: the four stages, left to right",
         "Here the whole pipeline is on one page. New source data arrived minutes ago, "
         "Databricks processed it, Snowflake loaded it, and the app serves it."),
        ("0:45", "1:00", "scroll to the charts: micro-batches and lag per hour",
         "And the charts show it ran every hour without a gap. We recorded this while the "
         "pipeline was running."),
    ])  # fmt: skip


def s_demo_app(deck: Deck, d: dict):
    demo_slide(deck, "app", "xuefei", "Live demo: the Q4 panel and Claude", [
        ("0:00", "0:20", "Streamlit Q4 Live panel, top: Newest actual, Data age, Alerts",
         "This is our live panel. The newest data is less than an hour old, and here are the "
         "alerts right now."),
        ("0:20", "0:45", "scroll to the alerts table",
         "Each row is one operator or zone in one hour. Elevated means the error is above its "
         "normal level. Alert means it is one and a half times the normal level or more."),
        ("0:45", "1:00", "open “SQL behind this”",
         "Every number on this page comes from SQL, and you can see it here."),
        ("1:00", "1:15", "switch to Claude and type the question",
         "We can also ask Claude. Here we ask which operators are alerting now."),
        ("1:15", "2:00", "Claude calls live_alerts and answers; hold on the answer",
         "Claude uses our read-only tools and answers from the warehouse. It can only read the "
         "data. It cannot change anything."),
    ])  # fmt: skip


# ------------------------------------------------------------------ appendix
def a_divider(deck: Deck):
    s = deck.slide(None, "", dark=True)
    text(s, 0.8, 2.8, 11.5, 1.0, "Appendix", size=44, bold=True, color=WHITE)
    text(s, 0.8, 3.8, 11.5, 0.6, "Backup for questions: details, scope and evidence", size=20,
         color=ICE)  # fmt: skip
    deck.notes(s, "Backup slides for questions.")


def a_zones(deck: Deck, d: dict):
    s = deck.slide(None, "New York: zone errors cancel in the system total", appendix=True)
    nz = d["nyz"]
    cats = [ZONE_NAMES.get(r["ZONE_NAME"], r["ZONE_NAME"]) for r in nz]
    vals = [num(r["MAPE"]) * 100 for r in nz]
    bar_chart(s, 0.45, 1.4, 7.3, 5.5, cats, [("MAPE %", vals)],
              title=f"Day-ahead MAPE by NYISO zone (system: {d['sys_mape'] * 100:.1f}%)",
              point_colors=[AMBER if v > d["sys_mape"] * 100 else BLUE for v in vals],
              vmax=max(vals) * 1.18)  # fmt: skip
    w = nz[0]
    text(s, 8.1, 1.6, 4.65, 5.0,
         [[(f"{d['nyz_above']} of {len(nz)} zones ", {"bold": True, "color": BLUE}),
           (f"miss more than the NYISO system as EIA reports it "
            f"({d['sys_mape'] * 100:.1f}%).", {})],
          [(f"{ZONE_NAMES.get(w['ZONE_NAME'], w['ZONE_NAME'])} ", {"bold": True, "color": BLUE}),
           (f"misses {num(w['RATIO_TO_SYSTEM']):.1f}× the system "
            f"({pct(num(w['MAPE']))}).", {})],
          [("Why  ", {"bold": True, "color": BLUE}),
           ("over- and under-forecasts in different zones partly cancel in the sum, so alerts "
            "and costs belong at the zone.", {})],
          [("Join  ", {"bold": True, "color": BLUE}),
           ("NYISO zone facts vs EIA's NYIS BA on the UTC hour: a cross-source join.", {})]],
         size=14, space_after=10)  # fmt: skip
    deck.notes(s, "Backup: New York zones against the system total.")


def a_scope(deck: Deck, d: dict):
    s = deck.slide(None, "Scope: what is in the warehouse, and what we trimmed", appendix=True)
    rows_ = [
        ("EIA-930 demand and forecast", "2015-07 → live", "all BAs; hourly"),
        ("NYISO load, load forecast, zone prices", "2015 → live", "11 zones; 5-min and hourly"),
        ("NYISO generator-node prices", "2024 → live", "full history since 2005 measured "
                                                       "(12 GB zipped, ~1 B rows), not loaded"),
        ("Station temperatures (NOAA ISD)", "2015 → 2026", "120 weather points; drive the "
                                                          "regimes"),
        ("Forecast and ERA5 temperatures", "2023-07 → 2026", "Q2's window"),
    ]  # fmt: skip
    y = 1.55
    for i, (what, when, note) in enumerate(rows_):
        box(s, 0.6, y + i * 0.82, 12.15, 0.72, fill=CARD)
        text(s, 0.8, y + i * 0.82, 4.6, 0.72, what, size=14, bold=True, anchor=MSO_ANCHOR.MIDDLE)
        text(s, 5.5, y + i * 0.82, 2.3, 0.72, when, size=14, color=BLUE, bold=True,
             anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
        text(s, 7.9, y + i * 0.82, 4.7, 0.72, note, size=12, anchor=MSO_ANCHOR.MIDDLE)
    text(s, 0.6, 5.85, 12.1, 1.0,
         "Scoped for the demo, not complete: the pipeline handles the full history (the same "
         "batch job and MERGE), but loading ~1 B nodal rows would add cost without changing an "
         "answer. Q3 was the agreed trim; we kept the zone level and a 2024+ node level.",
         size=13)  # fmt: skip
    deck.notes(s, "Backup: data scope.")


def a_engineering(deck: Deck, d: dict):
    s = deck.slide(None, "Engineering: tests, deploy, cost and teardown", appendix=True)
    items = [
        (str(N_TESTS), "unit tests (pytest) and ruff on every push, in GitHub Actions"),
        ("0 keys", "deploys authenticate with Workload Identity Federation; secrets live in "
                   "Secret Manager"),
        ("1 script", "tools/gcp/99_teardown.ps1: pause everything, or list (-DryRun) and delete "
                     "every resource"),
        ("Free tiers", "GCP trial credits, Databricks Free Edition, a Snowflake trial; Cloud "
                       "SQL stopped when idle"),
    ]  # fmt: skip
    for i, (big, lab) in enumerate(items):
        x, y = 0.6 + (i % 2) * 6.15, 1.6 + (i // 2) * 2.3
        stat(s, x, y, 6.0, 2.1, big, lab, big_size=34, big_h=0.8)
    deck.notes(s, "Backup: engineering practices.")


def a_evidence(deck: Deck, d: dict):
    s = deck.slide(None, "Where every number comes from", appendix=True)
    ev = [
        ("numbers/", "Q1–Q4 on two engines", "tools/check_numbers.py"),
        ("reconciliation/", "source manifests vs warehouse", "tools/reconcile.py"),
        ("warehouse/", "all app queries, row counts, load log",
         "tools/export_warehouse_evidence.py"),
        ("lake/", "layer counts, micro-batches, revisions", "tools/export_lake_evidence.py"),
        ("eda/", "shape, blanks, outliers, surprises", "batch job eda step"),
        ("final/", "every live poller run", "tools/gcp/export_evidence.ps1"),
        ("cloudsql/, scd2/", "SCD2 reload and node lifecycle", "tools/gcp/12_load_reference.ps1"),
    ]  # fmt: skip
    for i, (folder, what, script) in enumerate(ev):
        y = 1.5 + i * 0.72
        box(s, 0.6, y, 12.15, 0.62, fill=CARD)
        text(s, 0.8, y, 2.8, 0.62, f"docs/evidence/{folder}", size=13, bold=True, color=BLUE,
             anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
        text(s, 4.2, y, 4.4, 0.62, what, size=13, anchor=MSO_ANCHOR.MIDDLE)
        text(s, 8.6, y, 4.0, 0.62, script, size=12, color=GREY, anchor=MSO_ANCHOR.MIDDLE)
    deck.notes(s, "Backup: evidence index.")


# ------------------------------------------------------------------ scripts
def write_scripts(deck: Deck) -> str:
    lines = [
        "# GridWatch final presentation: speaker scripts",
        "",
        f"Generated by `tools/build_final_deck.py` from `docs/evidence/`. Timings: {WPM} words "
        "per minute on slides; a demo slide lasts as long as its video. The same text is in "
        "each slide's speaker notes. Bracketed [...] parts are cues (on a demo slide: the time "
        "in the video and what it shows), not words to say.",
        "",
    ]
    total, first = 0.0, {}
    for key, (name, stage, what) in SPEAKERS.items():
        parts = [(n, h, b, sec) for sp, n, h, b, sec in deck.script if sp == key]
        first[key] = parts[0][0]
        words = sum(len(CUE.sub("", b).split()) for _, _, b, sec in parts if sec is None)
        demo_s = sum(sec for *_, sec in parts if sec is not None)
        mins = words / WPM + demo_s / 60
        total += mins
        demo = f" + {demo_s:.0f} s of demo video" if demo_s else ""
        lines += [f"## Stage {stage}: {what} ({name})", "",
                  f"Slides {', '.join(str(p[0]) for p in parts)} · {words} words{demo} · "
                  f"about {mins:.1f} min", ""]  # fmt: skip
        for n, h, b, _ in parts:
            lines += [f"### Slide {n}: {h or 'Title'}", "", b, ""]
    demos = [(n, h) for _, n, h, _, sec in deck.script if sec is not None]
    cuts = ", ".join(f"slide {first[k]} ({SPEAKERS[k][0].split()[0]})" for k in SPEAKERS)
    lines += [
        f"**Total: about {total:.1f} min**, demo videos included.",
        "",
        "## Recording run sheet (each speaker records their own part)",
        "",
        "1. Everyone records from the same frozen deck, built by `tools\\freeze_deck.ps1` with "
        "the two demo videos embedded. Do not rebuild it once the team starts recording.",
        "2. Edgar records the demo videos first, silent, 16:9 (screen set to 2560x1440), browser "
        "full screen (no "
        "address bar, account or project ID on screen): "
        + "; ".join(f"slide {n} ({h})" for n, h in demos)
        + ". The time marks in the scripts are the shot list.",
        "3. Each speaker: open the deck, PowerPoint → Record → From current slide, starting on "
        "your first slide. Speak the script. On a demo slide the video starts by itself: speak "
        "over it at the time marks and move on only when it has ended. Stop after your last "
        "slide. In a copy of the deck delete the other speakers' slides, then File → Export → "
        "Create a Video (1080p, use recorded timings and narrations).",
        f"4. Editing: join the four videos in order. The cut points are each speaker's first "
        f"slide: {cuts}. Trim the silence at each cut, even out the volume, export one 1080p "
        f"MP4.",
        "5. Check: about 15 minutes, clear audio, nothing private on screen.",
        "",
    ]
    return "\n".join(lines)


def build() -> Deck:
    d = derive()
    deck = Deck()
    for f in (s_title, s_problem, s_sources, s_architecture, s_streaming, s_demo_pipeline,
              s_revisions, s_lakehouse, s_eda, s_eda_design, s_model, s_scd2, s_queries,
              s_proof, s_q1, s_q2, s_q3, s_q4, s_demo_app, s_conclusions):  # fmt: skip
        f(deck, d)
    a_divider(deck)
    for f in (a_zones, a_scope, a_engineering, a_lessons, a_evidence):
        f(deck, d)
    return deck


if __name__ == "__main__":
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    deck = build()
    deck.prs.save(OUT)
    OUT_SCRIPTS.write_text(write_scripts(deck), encoding="utf-8")
    print(OUT)
    print(OUT_SCRIPTS)
