"""Build the final presentation deck and the speaker scripts from docs/evidence (numbers are
read, never typed).

    python tools/build_final_deck.py
      -> docs/checkin/final/GridWatch_Final.pptx          15 slides + appendix, speaker notes
      -> docs/checkin/final/GridWatch_Final_scripts.md    one script per member, with timings

Both outputs are gitignored (decks and reports stay local). Screenshots are optional: put PNGs
in data/deck/screens/ (q4_live.png, q1_ranking.png) and the deck uses them; otherwise it draws
a placeholder. Re-run after the evidence is re-exported on recording day.
Style follows the Week 8 deck: navy title slides, white content slides, light cards, amber
accent, Calibri. Each content slide carries a chip with the stage and the speaker.
"""

from __future__ import annotations

import csv
import json
import re
import statistics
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
WPM = 140  # speaking pace used for the timing estimates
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
    out = EDA["outliers"]["ba_hour_outliers"][0]
    d["outlier_share"] = float(out["outlier_share"])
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
    script: list = field(default_factory=list)  # (speaker, slide no, title, notes)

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

    def notes(self, s, body: str):
        s.notes_slide.notes_text_frame.text = body
        speaker, n, heading = s._gw
        self.script.append((speaker, n, heading, body))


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
        "Hi, we are Team 5. Our project is GridWatch. Every day the balancing authorities that "
        "run the U.S. grid commit power plants against a day-ahead demand forecast. When the "
        "weather makes that forecast miss, someone pays. GridWatch measures when, where and in "
        "what weather those forecasts miss, what a miss costs in New York, and it flags misses "
        "live. Each of us owns one stage of the pipeline and will present it: I am Edgar and I "
        "built the real-time streaming; Lewen built the historical batch and the lakehouse; "
        "Wenyu built the operational store and the dimensional model; and Xuefei built the "
        "analytics and the serving layer.")  # fmt: skip


def s_problem(deck: Deck, d: dict):
    s = deck.slide("edgar", "Grid operators commit plants a day ahead, against a forecast")
    qs = [
        ("Q1", "Where & when", "Which operators miss most, by season, hour and temperature, "
                               "2015–2026?"),
        ("Q2", "Why", "How much of a miss follows the weather forecast's own error?"),
        ("Q3", "Cost", "In New York, how far apart are day-ahead and real-time prices in miss "
                       "hours?"),
        ("Q4", "Now", "Compare real-time load to the forecast and alert when the error beats "
                      "that operator's norm for similar weather."),
    ]  # fmt: skip
    for i, (q, head, body) in enumerate(qs):
        x, y = 0.6 + (i % 2) * 3.55, 1.55 + (i // 2) * 2.05
        box(s, x, y, 3.42, 1.9, fill=CARD)
        text(s, x + 0.2, y + 0.15, 1.0, 0.5, q, size=26, bold=True, color=AMBER)
        text(s, x + 1.05, y + 0.2, 2.2, 0.45, head, size=18, bold=True)
        text(s, x + 0.2, y + 0.75, 3.05, 1.1, body, size=13)
    rx, rw = 7.95, 4.78
    text(s, rx, 1.5, rw, 0.4, "Four public sources, joined on the hour", size=16, bold=True,
         color=BLUE)  # fmt: skip
    srcs = [
        ("EIA-930", f"{d['n_bas']} balancing authorities since 2015 ({d['active_bas']} today): "
                    "hourly demand and day-ahead forecast, live through API v2"),
        ("NYISO", "5-minute load and real-time prices, day-ahead prices and load forecast, "
                  "11 zones and ~750 price nodes"),
        ("Weather", "NOAA ISD stations, ERA5 reanalysis and the archived GFS day-ahead "
                    "temperature forecast (Open-Meteo)"),
        ("Census", "City populations, to weight each operator's weather points"),
    ]  # fmt: skip
    for i, (name, body) in enumerate(srcs):
        y = 1.95 + i * 0.98
        box(s, rx, y, rw, 0.86, fill=NAVY)
        text(s, rx + 0.18, y, 1.25, 0.86, name, size=15, bold=True, color=AMBER,
             anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
        text(s, rx + 1.45, y, rw - 1.6, 0.86, body, size=12, color=WHITE,
             anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
    text(s, 0.6, 5.85, 12.1, 0.9,
         [[("Why it matters  ", {"bold": True, "color": BLUE}),
           ("A forecast that misses high wastes committed plants; one that misses low forces "
            "real-time purchases or emergency actions. Knowing where and in what weather misses "
            "happen tells an operator when to hold extra reserve.", {})]],
         size=14)  # fmt: skip
    deck.notes(s,
        "We ask four questions. Q1: which operators miss most, and in which season, hour and "
        "temperature. Q2: how much of a miss is the weather forecast's own fault. Q3: in New "
        "York, what a miss costs, using the gap between day-ahead and real-time prices. And Q4: "
        "a live panel that compares real-time load with the forecast and alerts when the error "
        "is unusual for that operator in similar weather. We join four public sources on the "
        "hour: EIA's grid monitor for every balancing authority, NYISO's five-minute load and "
        "prices, three kinds of temperature data, and Census populations to weight the weather "
        "points.")  # fmt: skip


def s_architecture(deck: Deck, d: dict):
    s = deck.slide("edgar", "One cloud tool per job, end to end")
    cols = [
        ("INGEST", "Cloud Run jobs", "Docker pollers on Cloud Scheduler: NYISO every 5 min, "
                                     "EIA hourly", 1),
        ("LAND", "Cloud Storage + Pub/Sub", "raw files under idempotent names; one event per "
                                           "landed batch", 1),
        ("TRANSFORM", "Databricks", "Auto Loader + Structured Streaming into Bronze → Silver → "
                                    "Gold Delta", 2),
        ("WAREHOUSE", "Snowflake", "star schema GRIDWATCH.DW, MERGE loads, hourly task", 3),
        ("SERVE", "Streamlit + Claude", "app on the warehouse; Claude over a read-only MCP "
                                        "server", 4),
    ]  # fmt: skip
    cw, gap, y0, ch = 2.22, 0.25, 1.75, 2.55
    stage_color = {1: AMBER, 2: BLUE, 3: GREEN, 4: RED}
    for i, (job, tool, body, stage) in enumerate(cols):
        x = 0.6 + i * (cw + gap)
        box(s, x, y0, cw, ch, fill=NAVY)
        text(s, x + 0.18, y0 + 0.15, cw - 0.36, 0.3, job, size=11, bold=True, color=AMBER)
        text(s, x + 0.18, y0 + 0.45, cw - 0.36, 0.75, tool, size=17, bold=True, color=WHITE)
        text(s, x + 0.18, y0 + 1.25, cw - 0.36, 1.25, body, size=12, color=ICE)
        box(s, x, y0 + ch + 0.08, cw, 0.1, fill=stage_color[stage], shape=MSO_SHAPE.RECTANGLE)
        if i < len(cols) - 1:
            arrow(s, x + cw + 0.02, y0 + ch / 2, x + cw + gap - 0.02, y0 + ch / 2)
    # operational store under TRANSFORM/WAREHOUSE
    ox, oy, ow, oh = 0.6 + 2 * (cw + gap) + 0.6, 5.0, 3.1, 1.05
    box(s, ox, oy, ow, oh, fill=CARD, line=GREEN)
    text(s, ox + 0.18, oy + 0.08, ow - 0.3, 0.3, "OPERATIONAL STORE", size=11, bold=True,
         color=GREEN)  # fmt: skip
    text(s, ox + 0.18, oy + 0.36, ow - 0.3, 0.65,
         "Cloud SQL PostgreSQL: reference data (BAs, zones, nodes, weather weights) with SCD2",
         size=11.5)  # fmt: skip
    arrow(s, ox + 0.5, oy, ox + 0.5, y0 + ch + 0.2, color=GREEN)
    arrow(s, ox + ow - 0.5, oy, ox + ow - 0.5, y0 + ch + 0.2, color=GREEN)
    text(s, 0.6, 5.0, 5.4, 1.2,
         [[("Deploy  ", {"bold": True, "color": BLUE}),
           ("GitHub Actions: ruff + pytest on every push, then Docker image → Artifact Registry "
            "→ Cloud Run (keyless, Workload Identity).", {})],
          [("Scale  ", {"bold": True, "color": BLUE}),
           (f"{millions(d['silver_rows'])} Silver rows; {fmt_int(d['gcs_objects'])} files "
            f"({d['gcs_gb']:.1f} GB) landed by the live stream.", {})]],
         size=12.5, space_after=6)  # fmt: skip
    legend = [(AMBER, "Stage 1 Edgar"), (BLUE, "Stage 2 Lewen"), (GREEN, "Stage 3 Wenyu"),
              (RED, "Stage 4 Xuefei")]  # fmt: skip
    for i, (c, lab) in enumerate(legend):
        x = 0.6 + i * 1.75
        box(s, x, 6.5, 0.3, 0.14, fill=c, shape=MSO_SHAPE.RECTANGLE)
        text(s, x + 0.38, 6.42, 1.35, 0.3, lab, size=10.5, color=GREY)
    deck.notes(s,
        "Here is the whole pipeline: one tool per job. Cloud Scheduler starts our Docker pollers "
        "as Cloud Run jobs: NYISO every five minutes, EIA every hour. They land raw files in "
        "Cloud Storage and announce each batch on Pub/Sub. Databricks picks the files up with "
        "Auto Loader and Structured Streaming and builds Bronze, Silver and Gold Delta tables. "
        "Gold is exported to Snowflake, where a star schema serves the Streamlit app and Claude "
        "through an MCP server. Reference data with full history lives in Cloud SQL. GitHub "
        "Actions tests every push and deploys the pollers without any stored keys. The coloured "
        "bars show who owns which stage.")  # fmt: skip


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
        f"The stream works in five steps. Each poll is a conditional GET, so an unchanged file "
        f"costs one 304. A file is named by its content hash, so a retry or a re-run cannot "
        f"create a duplicate. Each landed batch becomes one Pub/Sub event, and a sync job copies "
        f"it into the Databricks volume. Databricks Free Edition only allows availableNow "
        f"triggers, so the Structured Streaming job runs every fifteen minutes from its "
        f"checkpoint and MERGEs into Silver. Over {d['stream_days']:.1f} days we made "
        f"{fmt_int(d['polls'])} polls in {fmt_int(ST['executions'])} runs with "
        f"{ST['executions_failed']} failures; {fmt_int(d['landed'])} brought a new version. "
        f"Five-minute load reaches us about {d['lag_min']} minutes after real time, which is "
        f"NYISO's own posting delay. [DEMO, optional, about 30 s: the GCP console with the "
        f"poller's Cloud Run executions every 5 minutes, then the Databricks Jobs page with "
        f"gridwatch-stream runs every 15 minutes.]")  # fmt: skip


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
        f"The most important lesson of the stream: never treat a row as final. NYISO publishes "
        f"real-time prices for intervals that have not happened yet, and then rewrites them: "
        f"{pct(d['la_changed'], 0)} of those prices changed after we first saw them, against "
        f"{pct(d['after_changed'], 1)} of prices first seen after the fact. EIA revises too: "
        f"{pct(d['eia_revised'] / d['eia_keys'], 0)} of live BA-hours changed after first "
        f"posting. So every table keys on entity and interval and MERGEs, latest revision wins. "
        f"Sources also fail. On November 26 EIA's API was down most of the day. That exposed a "
        f"bug of ours: the retries could outlast the Cloud Run timeout. We added a deadline, "
        f"verified it live, and when EIA came back our 48-hour re-read refilled the gap by "
        f"itself. Now Lewen will show what happens inside Databricks.")  # fmt: skip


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
        f"Thanks Edgar. Inside Databricks we use the medallion pattern. Bronze keeps every file "
        f"exactly as fetched, every revision included: {millions(d['bronze_rows'])} rows. Silver "
        f"has one row per natural key in UTC, latest revision wins: "
        f"{millions(d['silver_rows'])} rows, most of them five-minute nodal prices. The "
        f"important design choice is that the history backfill and the live stream MERGE into "
        f"the same Silver tables on the same key, so history and live data can never disagree. "
        f"Gold holds the answers: forecast error per BA-hour and per zone-hour, joined with "
        f"weather, plus the p90 error norms that drive the alerts. The backfill read "
        f"{fmt_int(d['history_files'])} history files in chunks of a year or a month. Free "
        f"Edition can stop a run when its usage limit is hit, so every file is logged once it "
        f"reaches Bronze: a killed run loses at most one chunk, resumes there, and never reads "
        f"a file twice, and the Silver MERGE makes a re-run a no-op. Two classic traps: "
        f"daylight saving time, where we resolved {fmt_int(d['dst_resolved'])} repeated "
        f"fall-back rows with the EST/EDT column, and checked it: each of the "
        f"{d['dst_fall_days']} fall-back days has 25 hours and each of the "
        f"{d['dst_spring_days']} spring-forward days 23. And duplicates: "
        f"{fmt_int(d['deduped'])} removed on the natural key.")  # fmt: skip


def s_eda(deck: Deck, d: dict):
    s = deck.slide("lewen", "EDA: what the data looked like before we trusted it")
    years = [y for y, _, _ in d["blank_years"]]
    bar_chart(s, 0.45, 1.4, 6.2, 3.2, years,
              [("blank demand", [b * 100 for _, b, _ in d["blank_years"]]),
               ("blank forecast", [f * 100 for _, _, f in d["blank_years"]])],
              title="EIA-930: share of blank cells per year", kind=XL_CHART_TYPE.COLUMN_CLUSTERED,
              fmt='0"%"', colors=(BLUE, AMBER), legend=True, labels=False, gap=60,
              vmax=None, value_axis=True)  # fmt: skip
    cards = [
        (f"{pct(d['ape_p50'])} · {pct(d['ape_p90'], 0)}",
         f"median and p90 absolute error per BA-hour; p99 is {pct(d['ape_p99'], 0)}"),
        (pct(d["outlier_share"]), "of BA-hours miss by more than 50%: reporting errors, "
                                  "excluded as outliers"),
        (f"{len(d['suspects'])} BAs", f"carry a persistent bias > 10% (worst "
                                     f"{d['worst_suspect']}\u00a0"
                                     f"{signed_pct(d['worst_suspect_bias'])}): "
                                     "flagged dq_suspect, not ranked"),
    ]  # fmt: skip
    for i, (big, lab) in enumerate(cards):
        stat(s, 0.6 + i * 2.05, 4.8, 1.95, 2.05, big, lab, big_size=20, big_h=0.55)
    rx, rw = 6.95, 5.8
    text(s, rx, 1.45, rw, 0.4, "Surprises, and how each one was checked", size=16, bold=True,
         color=BLUE)  # fmt: skip
    sur = [
        (f"{fmt_int(d['nonpos_hours'])} h", f"of zero or negative demand reported by "
                                           f"{d['nonpos_ba']}"),
        (f"{d['cong_slope']:.3f}", "slope of LBMP − losses on congestion: NYISO publishes "
                                  "congestion with the opposite sign"),
        (f"r = {d['isd_corr']:.3f}", f"station (NOAA) vs ERA5 temperature over "
                                     f"{millions(d['isd_n'])} point-hours; mean gap "
                                     f"{d['isd_mad']:.1f} °F"),
        (f"{d['cross_median']:.2f}%", f"median gap between EIA's NYIS demand and the sum of "
                                      f"NYISO's zones, {fmt_int(d['cross_hours'])} hours"),
        (pct(d["la_changed"], 0), "of look-ahead real-time prices revised later (the stream's "
                                  "MERGE design)"),
    ]  # fmt: skip
    for i, (big, lab) in enumerate(sur):
        y = 1.92 + i * 0.98
        box(s, rx, y, rw, 0.86, fill=CARD)
        text(s, rx + 0.18, y, 1.55, 0.86, big, size=16, bold=True, color=BLUE,
             anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
        text(s, rx + 1.8, y, rw - 1.95, 0.86, lab, size=12, anchor=MSO_ANCHOR.MIDDLE)
    deck.notes(s,
        f"Before trusting any number we explored the data at full scale. About "
        f"{pct(d['blank_demand_mean'], 0)} of EIA demand and forecast cells are blank, every year. "
        f"The typical BA-hour misses by {pct(d['ape_p50'])}, the p90 is {pct(d['ape_p90'], 0)}, "
        f"and {pct(d['outlier_share'])} of hours miss by more than half: those are reporting "
        f"errors, so we exclude them. {len(d['suspects'])} operators carry a persistent bias over "
        f"ten percent, so we flag them instead of ranking them. Some surprises: "
        f"{d['nonpos_ba']} reports {fmt_int(d['nonpos_hours'])} hours of zero or negative "
        f"demand; NYISO publishes congestion with the opposite sign, a regression slope of "
        f"exactly minus one; station and reanalysis temperatures agree with a correlation of "
        f"{d['isd_corr']:.3f}; and EIA's New York demand matches the sum of NYISO's zones within "
        f"{d['cross_median']:.2f} percent. Wenyu will take it from here into the "
        f"warehouse.")  # fmt: skip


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
        f"Thanks Lewen. In Snowflake we built a star schema with one fact per question. The core "
        f"is FACT_BA_HOUR, one balancing authority for one hour, {millions(fr['DW.FACT_BA_HOUR'])} "
        f"rows. We chose that grain because it is the finest grain at which EIA publishes both "
        f"demand and the day-ahead forecast, and weather joins at the hour. It answers Q1 and Q2. "
        f"New York gets a zone-hour fact with prices for the cost question, and the node-price "
        f"fact holds {millions(fr['DW.FACT_NODE_PRICE_HOUR'])} rows. The live alerts and their "
        f"norms are facts too. The dimensions marked SCD2 change over time: operators, zones, "
        f"price nodes and the population weights that map weather to each operator. A fact "
        f"always joins the version that was valid at its hour.")  # fmt: skip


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
        f"The operational side is Cloud SQL: a normalized reference schema for operators, zones, "
        f"price nodes, weather points and the population weights. Every table is SCD2. A load "
        f"compares the new file with the current version, closes what changed and inserts the "
        f"new version, and leaves the rest alone, so it is re-runnable: loading the same files "
        f"again changed zero rows. This history is real: {d['retired_bas']} operators retired "
        f"between 2015 and 2026 and keep a closed version, and {d['nodes_new']} price nodes "
        f"first appeared since 2024, including offshore wind nodes that showed up in the "
        f"live feed on {d['newest_node_date']}. Because facts join the version valid at their "
        f"hour, an old chart never changes when an operator merges later.")  # fmt: skip


def s_proof(deck: Deck, d: dict):
    s = deck.slide("wenyu", "Prove the numbers: three independent checks, all passing")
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
        "Alerts cleared in Gold stayed in Snowflake: exports carry only rows that exist.",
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
    deck.notes(s,
        f"How do we know the numbers are right? Three independent checks. Reconciliation "
        f"compares every export manifest from Databricks, its rows, key range and column sums, "
        f"with Snowflake after the MERGE: {d['recon_checks']} checks, {d['recon_failed']} failed. "
        f"Second, we recomputed every Q1 to Q4 answer twice: the app's SQL on the Snowflake star "
        f"and completely independent Spark SQL on Databricks Gold. All {d['num_cmp']} "
        f"comparisons match, which proves the star schema's joins and not just the load. Third, "
        f"key and SCD2 checks, {d['key_passed']} of {d['key_checks']}. These checks earned their "
        f"keep: they caught four real bugs, from duplicate keys to alerts that stayed in "
        f"Snowflake after Gold had cleared them. Loads are idempotent: of "
        f"{millions(d['loaded'])} rows delivered, MERGE changed only {millions(d['merged'])}. "
        f"Xuefei will now show what the numbers say.")  # fmt: skip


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
    w0 = d["worst5"][0]
    deck.notes(s,
        f"Thanks Wenyu. Q1, where and when. On the left, the five worst operators next to the "
        f"big ISOs. Size matters: the big markets miss by about "
        f"{pct(min(num(r['MEDIAN_APE']) for r in d['isos']))} to "
        f"{pct(max(num(r['MEDIAN_APE']) for r in d['isos']))} in a typical hour, while small "
        f"operators like {w0['BA_CODE']} miss by {pct(num(w0['MEDIAN_APE']))}: one big customer "
        f"is a large share of their load. On the right, error against the actual temperature, "
        f"per season. Every season has the same shape: mild weather is easiest, and both tails "
        f"miss more. In summer, hours at 90 degrees or more miss by {pct(d['summer_hot'])} "
        f"versus {pct(sm_v)} in mild hours. The worst hour of the day is the late-afternoon "
        f"ramp: {hour_label(hours['summer'][0])} in summer, {hour_label(hours['winter'][0])} in "
        f"winter.")  # fmt: skip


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
        f"Q2, why. We measure the weather forecast's own miss: the day-ahead temperature "
        f"forecast minus the actual, weighted by population over each operator's weather points. "
        f"When the temperature forecast is off by {spoken_band(last['BIN_LABEL'])}, "
        f"the load forecast misses {d['bin_lift']:.2f} times as much as when it is within one "
        f"degree, and the p90 rises even more. But per operator the median R-squared is only "
        f"{pct(d['r2_median'])}, and the highest is {pct(d['r2_max'])}: in an ordinary hour, "
        f"the weather forecast explains very little. "
        f"It is the tail that it drives: in {pct(d['miss_share_up'], 0)} of operators, the "
        f"hours that missed had larger temperature errors than normal hours. So a weather "
        f"forecast miss is a warning sign for a load miss, not the everyday cause.")  # fmt: skip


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
        f"Q3, cost, in New York where we have zone prices. In New York City miss hours, the "
        f"real-time price runs {d['nyc_gap_miss']:.2f} dollars per megawatt-hour above "
        f"day-ahead; in normal hours it runs {abs(d['nyc_gap_normal']):.2f} below. Multiplying "
        f"the mis-forecast megawatts by that price gap gives a cost proxy: about "
        f"{d['nyc_cost_miss']:,.0f} dollars per miss hour against {d['nyc_cost_normal']:,.0f} "
        f"per normal hour, {ratio:.0f} times as much. Across the zones, miss hours are "
        f"{pct(d['miss_hour_share'], 0)} of the hours but carry {pct(d['miss_cost_share'], 0)} "
        f"of the cost. It is an indicator, not a settlement, but it shows where a better "
        f"forecast pays.")  # fmt: skip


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
           ("error above the p90 norm for the same month, hour and temperature regime.", {})],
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
           ("“Which operators are alerting now, and is that unusual for this weather?”",
            {"italic": True})]],
         size=12, color=WHITE, space_after=6)  # fmt: skip
    deck.notes(s,
        "Q4 is live. [DEMO: switch to the app, Q4 Live panel.] The panel compares real-time "
        "load with the day-ahead forecast for every operator and New York zone. An hour is "
        "elevated when its error beats that entity's p90 norm for the same month, hour and "
        "temperature regime, and it is an alert at one and a half times the norm. Each "
        "alert's SQL is one click away. [DEMO: open 'SQL behind this'.] We also connected "
        "Claude to the warehouse through an MCP server with six read-only tools. [DEMO: ask "
        "Claude which operators are alerting and whether that is unusual.] It can only read, "
        "through a read-only role, a parser that allows a single SELECT, and a row "
        "limit.")  # fmt: skip


def s_close(deck: Deck, d: dict):
    s = deck.slide("xuefei", "Closing: what we learned", dark=True)
    text(s, 0.8, 0.75, 11.5, 0.8, "What we learned", size=34, bold=True, color=WHITE)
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
    cw = 2.85
    for i, (head, body) in enumerate(lessons):
        x = 0.8 + i * (cw + 0.12)
        box(s, x, 1.75, cw, 2.1, fill=NAVY_CARD, line=NAVY_LINE)
        text(s, x + 0.2, 1.88, cw - 0.4, 0.8, head, size=16, bold=True, color=AMBER)
        text(s, x + 0.2, 2.7, cw - 0.4, 1.1, body, size=12.5, color=WHITE)
    text(s, 0.8, 4.15, 11.6, 0.4, "Next", size=18, bold=True, color=WHITE)
    text(s, 0.8, 4.6, 11.6, 1.2,
         "Live NWS observations in the panel  ·  the full ~1 B-row nodal price history  ·  "
         "alerts pushed to operators through Pub/Sub", size=14, color=ICE)  # fmt: skip
    text(s, 0.8, 5.55, 11.6, 0.8, "Thank you. Questions?", size=30, bold=True, color=AMBER)
    text(s, 0.8, 6.4, 11.8, 0.4,
         f"Everything re-deploys from the repo: infrastructure scripts, DDL, jobs and "
         f"{N_TESTS} tests. Evidence of every number: docs/evidence/.", size=12,
         color=ICE)  # fmt: skip
    deck.notes(s,
        "To close, four lessons. Never trust a first sighting: key on entity and interval and "
        "MERGE. Design for the source failing: bounded retries, idempotent names, and re-reads "
        "that heal gaps. Prove the numbers twice: the second engine and the reconciliation "
        "caught bugs our unit tests did not. And let the platform shape the design: free tiers "
        "pushed us to scheduled availableNow streaming and a sync job, and it held up. Next we "
        "would add live weather observations, the full billion-row price history, and push "
        "alerts to operators. Everything re-deploys from the repository. Thank you, we are "
        "happy to take questions.")  # fmt: skip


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
        f"Generated by `tools/build_final_deck.py` from `docs/evidence/` (timings at {WPM} "
        "words per minute). The same text is in each slide's speaker notes. Bracketed "
        "[DEMO ...] lines are cues, not words to say.",
        "",
    ]
    total = 0.0
    for key, (name, stage, what) in SPEAKERS.items():
        parts = [(n, h, b) for sp, n, h, b in deck.script if sp == key]
        words = sum(len(CUE.sub("", b).split()) for _, _, b in parts)  # cues are not spoken
        mins = words / WPM
        total += mins
        lines += [f"## Stage {stage}: {what} ({name})", "",
                  f"Slides {', '.join(str(n) for n, _, _ in parts)} · {words} words · "
                  f"about {mins:.1f} min", ""]  # fmt: skip
        for n, h, b in parts:
            lines += [f"### Slide {n}: {h or 'Title'}", "", b, ""]
    lines += [
        f"**Total: about {total:.1f} min** (+ the live demo inside slide 14).",
        "",
        "## Recording run sheet",
        "",
        "1. The day before: the one Databricks catch-up run; 2-3 h before: unpause the stream "
        "(both commands in docs/plan.md). Sign in to gcloud; `tools\\gcp\\status.ps1` shows "
        "all schedulers ENABLED.",
        "2. Before recording, open and warm up: the deck in slide-show mode; the Streamlit app "
        "(Snowsight → Projects → Streamlit → GRIDWATCH_APP) on the Q4 Live panel; a Claude "
        "chat with the GridWatch MCP server; the GCP console on the poller's Cloud Run "
        "executions; the Databricks Jobs page for gridwatch-stream.",
        "3. Record the slides with every speaker. Slide 4 (optional): 30 s of the GCP console "
        "and the Databricks Jobs page. Slide 14: the Q4 panel → 'SQL behind this' → one "
        "Claude question → back to the slides.",
        "4. After: export the evidence and rebuild this deck (handoff.md, recording-day "
        "checklist), then pause everything with `tools\\gcp\\99_teardown.ps1`.",
        "",
    ]
    return "\n".join(lines)


def build() -> Deck:
    d = derive()
    deck = Deck()
    for f in (s_title, s_problem, s_architecture, s_streaming, s_revisions, s_lakehouse, s_eda,
              s_model, s_scd2, s_proof, s_q1, s_q2, s_q3, s_q4, s_close):  # fmt: skip
        f(deck, d)
    a_divider(deck)
    for f in (a_zones, a_scope, a_engineering, a_evidence):
        f(deck, d)
    return deck


if __name__ == "__main__":
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    deck = build()
    deck.prs.save(OUT)
    OUT_SCRIPTS.write_text(write_scripts(deck), encoding="utf-8")
    print(OUT)
    print(OUT_SCRIPTS)
