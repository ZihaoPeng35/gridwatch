"""Build the Week 8 check-in deck from docs/evidence/week8 (numbers are read, not typed).

    python tools/build_week8_deck.py   ->  docs/checkin/week8/GridWatch_Week8_Checkin.pptx
                                           docs/checkin/week8/GridWatch_Week8_Checkin_presenter.pptx

Style follows GridWatch_Intro.pptx: navy title slides, white content slides, light cards,
amber accent, Calibri.
"""

from __future__ import annotations

import csv
import json
from pathlib import Path

from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.dml.color import RGBColor
from pptx.enum.chart import XL_CHART_TYPE, XL_LABEL_POSITION
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Inches, Pt

from ingest.eia import REGIONS as EIA_REGIONS

ROOT = Path(__file__).resolve().parents[1]
EV = ROOT / "docs" / "evidence" / "week8"
OUT = ROOT / "docs" / "checkin" / "week8" / "GridWatch_Week8_Checkin.pptx"
OUT_PRESENTER = OUT.with_name("GridWatch_Week8_Checkin_presenter.pptx")  # + hidden backup

NAVY = RGBColor(0x12, 0x24, 0x38)
NAVY_CARD = RGBColor(0x26, 0x3A, 0x4F)
NAVY_LINE = RGBColor(0x3D, 0x52, 0x68)
AMBER = RGBColor(0xF2, 0xA9, 0x00)
BLUE = RGBColor(0x2E, 0x6D, 0xA4)
BLUE_DARK = RGBColor(0x23, 0x55, 0x80)
CARD = RGBColor(0xEE, 0xF3, 0xF8)
WHITE = RGBColor(0xFF, 0xFF, 0xFF)
GREY = RGBColor(0x5A, 0x6B, 0x7B)
ICE = RGBColor(0xC9, 0xD6, 0xE3)
GREEN = RGBColor(0x2E, 0x8B, 0x57)
FONT = "Calibri"

S = json.loads((EV / "summary.json").read_text())
# Test functions in tests/ (no parametrize, so this equals pytest's count).
N_TESTS = sum(
    line.startswith("def test_")
    for f in (ROOT / "tests").glob("test_*.py")
    for line in f.read_text(encoding="utf-8").splitlines()
)
ST = json.loads((EV / "stream_summary.json").read_text())  # from the live GCP stream
EIA_LIVE = bool(ST.get("eia_runs_ok"))


def et_time(iso_utc: str) -> str:
    from datetime import datetime
    from zoneinfo import ZoneInfo

    t = datetime.fromisoformat(iso_utc.replace("Z", "+00:00")).astimezone(
        ZoneInfo("America/New_York")
    )
    return t.strftime("%b %d %H:%M ET").replace(" 0", " ")


def read_csv(name: str) -> list[dict]:
    with open(EV / name, newline="") as f:
        return list(csv.DictReader(f))


# ------------------------------------------------------------------ helpers
def bg(slide, color):
    fill = slide.background.fill
    fill.solid()
    fill.fore_color.rgb = color


def box(slide, x, y, w, h, fill=None, line=None, shape=MSO_SHAPE.ROUNDED_RECTANGLE, dash=False):
    shp = slide.shapes.add_shape(shape, Inches(x), Inches(y), Inches(w), Inches(h))
    if shape == MSO_SHAPE.ROUNDED_RECTANGLE:
        shp.adjustments[0] = 0.06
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


def title(slide, t, color=NAVY):
    text(slide, 0.6, 0.42, 12.1, 0.9, t, size=34, bold=True, color=color, anchor=MSO_ANCHOR.MIDDLE)


def footer(slide, n, dark=False):
    c = ICE if dark else GREY
    text(
        slide,
        0.6,
        7.02,
        6,
        0.3,
        "GridWatch  ·  Team 5 Jet2 Holiday  ·  Week 8 check-in",
        size=10,
        color=c,
    )
    text(slide, 12.2, 7.02, 0.5, 0.3, str(n), size=10, color=c, align=PP_ALIGN.RIGHT)


def stat_card(slide, x, y, w, h, big, label, *, dark=True, big_size=36, big_w=2.6):
    box(slide, x, y, w, h, fill=NAVY_CARD if dark else CARD, line=NAVY_LINE if dark else None)
    text(slide, x + 0.25, y, big_w, h, big, size=big_size, bold=True,
         color=AMBER if dark else BLUE, anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
    text(slide, x + 0.25 + big_w, y, w - big_w - 0.45, h, label, size=14,
         color=WHITE if dark else NAVY, anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip


def fmt_int(n) -> str:
    return f"{int(n):,}"


# ------------------------------------------------------------------ numbers
ZONES = read_csv("nyiso_da_error_by_zone.csv")
zone_mape = {r["entity"]: float(r["mape_pct"]) for r in ZONES}
worst_zone = max((z for z in zone_mape if z != "NYISO"), key=zone_mape.get)
ZONE_NAMES = {
    "MHK VL": "Mohawk Valley", "CENTRL": "Central", "CAPITL": "Capital", "HUD VL": "Hudson Valley",
    "NORTH": "North", "GENESE": "Genesee", "WEST": "West", "MILLWD": "Millwood",
    "DUNWOD": "Dunwoodie", "LONGIL": "Long Island", "N.Y.C.": "New York City", "NYISO": "NYISO total",
}  # fmt: skip
sys_mape = S["system_mape_pct"]
suspects = S["eia_dq_suspect_bas"]
n_suspect = len(suspects)


def source_card(s, x, y, w, h, name, owner, live, rows):
    box(s, x, y, w, h, fill=CARD)
    text(s, x + 0.22, y + 0.14, w - 1.3, 0.4, name, size=19, bold=True)
    text(s, x + 0.22, y + 0.55, w - 0.4, 0.3, owner, size=11, color=GREY)
    chip = box(s, x + w - 1.0, y + 0.18, 0.8, 0.32, fill=GREEN if live else WHITE,
               line=None if live else BLUE, dash=not live)  # fmt: skip
    del chip
    text(s, x + w - 1.0, y + 0.18, 0.8, 0.32, "LIVE" if live else "NEXT", size=11, bold=True,
         color=WHITE if live else BLUE, align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
    text(s, x + 0.22, y + 1.0, w - 0.4, h - 1.1,
         [[(f"{label}  ", {"bold": True, "color": BLUE, "size": 12}), (body, {})]
          for label, body in rows],
         size=12.5, space_after=7)  # fmt: skip


def build(presenter: bool = False) -> Presentation:
    """3 slides to submit; presenter=True adds hidden backup slide 4 for Q&A."""
    prs = Presentation()
    prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)
    blank = prs.slide_layouts[6]
    lag_min = round(ST["pal_lag_seconds_median"] / 60)
    runs = ST["executions_succeeded"] + ST.get("eia_executions_succeeded", 0)
    failed = ST["executions_failed"] + (
        ST.get("eia_executions", 0) - ST.get("eia_executions_succeeded", 0)
    )
    # Respondents include EIA's regional totals (verified on a landed batch: all present).
    live_bas = ST["eia_respondents_max"] - len(EIA_REGIONS)

    # ---------------------------------------------------------- 1. data sources
    s = prs.slides.add_slide(blank)
    bg(s, WHITE)
    text(s, 0.6, 0.18, 12.1, 0.35,
         [[("GridWatch  ·  Team 5 Jet2 Holiday  ·  ", {"bold": True}),
           ("when, where and in what weather do day-ahead demand forecasts miss?", {})]],
         size=13, color=BLUE)  # fmt: skip
    title(s, "Three public sources; two already stream into Google Cloud")
    sources = [
        ("EIA-930", "U.S. Energy Information Administration · public domain", EIA_LIVE, [
            ("Has", "hourly demand and day-ahead demand forecast for every balancing authority (BA)"),
            ("History", f"Jul 2015 → now, 3.7 GB of CSV; {S['eia_rows'] / 1000:.0f}K BA-hours "
                        f"profiled across {S['eia_bas']} BAs"),
            ("Live", f"API v2 every hour: {live_bas} BAs + {len(EIA_REGIONS)} regional totals, "
                     "last 48 h re-read"),
            ("Handled", f"{S['eia_demand_null_pct']:.1f}% blank demand cells; values revised "
                        "after posting, so we upsert"),
        ]),
        ("NYISO", "New York ISO · academic use, no redistribution", True, [
            ("Has", "5-min load by zone, real-time and day-ahead prices (15 zones, 748 nodes), "
                    "day-ahead load forecast"),
            ("History", "monthly archives since 2005: ~63 GB raw, ~1 B node-price rows "
                        "(our volume path)"),
            ("Live", f"5 files polled every 5 min; load posts ~{lag_min} min behind real time"),
            ("Handled", "look-ahead prices revised later, DST repeated hour, ~292 timestamps "
                        "a day"),
        ]),
        ("Weather", "Open-Meteo (CC BY 4.0) · NWS · Census", False, [
            ("Has", "hourly temperature: actual (ERA5) and as forecast the day before"),
            ("History", "ERA5 actuals; archived weather forecasts from 2021"),
            ("Live", "NWS station observations, Open-Meteo forecast refresh"),
            ("Join", "weather points → BA, weighted by Census city population (answers Q2: why)"),
        ]),
    ]  # fmt: skip
    cw, gap = 3.95, 0.14
    for i, (name, owner, live, rows) in enumerate(sources):
        source_card(s, 0.6 + i * (cw + gap), 1.45, cw, 3.85, name, owner, live, rows)
    box(s, 0.6, 5.45, 12.13, 1.42, fill=NAVY)
    text(s, 0.85, 5.55, 7.9, 1.25,
         [[("Running in Google Cloud now", {"bold": True, "color": AMBER, "size": 15})],
          "Cloud Scheduler → Cloud Run poller (Docker, built from GitHub, CI on every push) → "
          "Cloud Storage, raw + JSONL under content-hash names → one Pub/Sub event per new file. "
          "Re-runs never duplicate."],
         size=13, color=WHITE, space_after=4)  # fmt: skip
    for i, (big, label) in enumerate(
        [(str(runs), "runs"), (str(failed), "failed"), (str(ST["gcs_raw_objects"]), "files")]
    ):
        x = 9.0 + i * 1.22
        text(s, x, 5.58, 1.15, 0.7, big, size=30, bold=True, color=AMBER, align=PP_ALIGN.CENTER)
        text(s, x, 6.28, 1.15, 0.4, label, size=13, color=ICE, align=PP_ALIGN.CENTER)
    s.notes_slide.notes_text_frame.text = (
        "We are Team 5, GridWatch: we measure when, where and in what weather day-ahead demand "
        "forecasts miss. We use three public sources. EIA-930 gives hourly demand and the "
        "day-ahead forecast for every balancing authority since 2015. NYISO adds five-minute load "
        "and prices for New York back to 2005, about a billion rows, which is our volume path. "
        "Weather explains the misses. Two of the three already stream in Google Cloud: Cloud "
        "Scheduler runs our Docker pollers, which land files in Cloud Storage and announce them "
        f"on Pub/Sub. {runs} runs so far, {failed} failed."
    )
    footer(s, 1)

    # ---------------------------------------------------------- 2. data model
    s = prs.slides.add_slide(blank)
    bg(s, WHITE)
    title(s, "Data model: one fact per question, at a grain we can defend")
    col_y = [1.55, 2.68, 3.81, 4.94]
    h = 0.98
    dims_l = [
        ("DIM_BA", "ba_sk · ba_code, region, publishes_forecast", True),
        ("BRIDGE_BA_WEATHER", "BA → weather points, Census population weights", True),
        ("DIM_WEATHER_POINT", "point_sk · lat, lon, city", False),
        ("DIM_TEMP_REGIME", "temperature bands for “similar weather”", False),
    ]
    dims_r = [
        ("DIM_DATE", "date_key · season, weekday, holiday", False),
        ("DIM_HOUR", "hour_key · local and UTC hour, peak flag", False),
        ("DIM_NYISO_ZONE", "zone_sk · ptid, name", True),
        ("DIM_PRICE_NODE", "node_sk · ptid, zone, 748 generator nodes", True),
    ]
    facts = [
        ("FACT_BA_HOUR", "1 BA × 1 hour  ·  ~6 M rows",
         "demand, day-ahead forecast, error %, temp actual vs forecast", "Q1 · Q2"),
        ("FACT_NYISO_ZONE_HOUR", "1 zone × 1 hour",
         "actual, DA forecast, DA and RT price, RT − DA gap", "Q3 · Q4"),
        ("FACT_NODE_PRICE_5MIN", "1 node × 5 min  ·  ~1 B rows",
         "real-time LBMP, losses, congestion", "Q3"),
        ("FACT_STREAM_RUN", "1 poll run × dataset",
         "records, bytes, lag, status", "evidence"),
    ]  # fmt: skip
    for x, dims in ((0.6, dims_l), (9.38, dims_r)):
        for (name, desc, scd2), y in zip(dims, col_y, strict=True):
            box(s, x, y, 3.35, h, fill=CARD)
            text(s, x + 0.2, y + 0.1, 2.4, 0.4, name, size=14, bold=True)
            text(s, x + 0.2, y + 0.45, 3.05, 0.5, desc, size=12, color=GREY)
            if scd2:
                box(s, x + 2.55, y + 0.12, 0.65, 0.3, fill=AMBER)
                text(s, x + 2.55, y + 0.12, 0.65, 0.3, "SCD2", size=11, bold=True,
                     align=PP_ALIGN.CENTER, anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
    for (name, grain, measures, q), y in zip(facts, col_y, strict=True):
        box(s, 4.3, y, 4.73, h, fill=NAVY)
        text(s, 4.5, y + 0.08, 3.3, 0.4, name, size=15, bold=True, color=WHITE)
        text(s, 7.75, y + 0.08, 1.1, 0.4, q, size=13, bold=True, color=AMBER, align=PP_ALIGN.RIGHT)
        text(s, 4.5, y + 0.4, 4.4, 0.3, grain, size=12, bold=True, color=ICE)
        text(s, 4.5, y + 0.66, 4.4, 0.3, measures, size=12, color=WHITE)
    text(
        s, 0.6, 6.12, 12.1, 0.8,
        [
            [("Grain  ", {"bold": True, "color": BLUE}),
             ("BA × hour is the finest grain at which EIA-930 publishes both demand and the day-ahead "
              "forecast; weather joins at the hour. Facts join the SCD2 version valid at "
              "that hour.", {})],
            [("Flow  ", {"bold": True, "color": BLUE}),
             ("Cloud SQL reference (SCD2) + Bronze files → Silver Delta (MERGE on natural key, "
              "latest revision wins) → Gold → Snowflake star.", {})],
        ],
        size=14, space_after=4,
    )  # fmt: skip
    s.notes_slide.notes_text_frame.text = (
        "Our data model has one fact per question. The core is FACT_BA_HOUR, one balancing "
        "authority for one hour: the finest grain at which EIA publishes both demand and the "
        "forecast, and where weather joins. It answers Q1 and Q2. New York gets a zone-hour fact "
        "with prices, and the billion-row node-price fact is the volume path. SCD2 covers what "
        "changes over time: operator footprints, price nodes, and the population weights that "
        "map weather to each operator."
    )
    footer(s, 2)

    # ---------------------------------------------------------- 3. first results + plan
    s = prs.slides.add_slide(blank)
    bg(s, WHITE)
    title(s, "Zones miss up to 3× the system; the lakehouse is next")
    order = sorted(zone_mape, key=zone_mape.get)
    cd = CategoryChartData()
    cd.categories = [ZONE_NAMES.get(z, z) for z in order]
    cd.add_series("Day-ahead MAPE %", [zone_mape[z] for z in order])
    gf = s.shapes.add_chart(
        XL_CHART_TYPE.BAR_CLUSTERED, Inches(0.45), Inches(1.4), Inches(6.3), Inches(5.5), cd
    )
    ch = gf.chart
    ch.has_legend = False
    ch.has_title = True
    ch.chart_title.text_frame.text = "Day-ahead forecast error by zone, MAPE % (Oct 1 – Nov 17)"
    tp = ch.chart_title.text_frame.paragraphs[0]
    tp.runs[0].font.size, tp.runs[0].font.bold = Pt(13), True
    tp.runs[0].font.color.rgb, tp.runs[0].font.name = NAVY, FONT
    plot = ch.plots[0]
    plot.gap_width = 45
    plot.has_data_labels = True
    dl = plot.data_labels
    dl.number_format, dl.number_format_is_linked = '0.0"%"', False
    dl.position = XL_LABEL_POSITION.OUTSIDE_END
    dl.font.size, dl.font.color.rgb, dl.font.name = Pt(11), NAVY, FONT
    ser = plot.series[0]
    for i, z in enumerate(order):
        pt = ser.points[i]
        pt.format.fill.solid()
        pt.format.fill.fore_color.rgb = AMBER if z == "NYISO" else BLUE
    ca, va = ch.category_axis, ch.value_axis
    ca.tick_labels.font.size, ca.tick_labels.font.color.rgb = Pt(11), GREY
    ca.tick_labels.font.name = FONT
    ca.format.line.color.rgb = ICE
    va.visible = False
    va.has_major_gridlines = False
    va.maximum_scale = max(zone_mape.values()) * 1.18
    va.minimum_scale = 0

    rx, rw = 7.05, 5.68
    text(s, rx, 1.42, rw, 0.4, "First results from real data", size=16, bold=True, color=BLUE)
    findings = [
        (f"{sys_mape:.1f}% vs {zone_mape[worst_zone]:.1f}%",
         f"NYISO total vs {ZONE_NAMES[worst_zone]}: zone misses cancel in the total, so alerts "
         "belong at the zone"),
        (f"{n_suspect} BAs",
         "with >10% bias every month are reporting errors, not forecasts: flagged, not ranked"),
        (f"{S['crosscheck_actual_diff_pct_median']:+.2f}%",
         f"EIA's NYIS vs NYISO's own load over {fmt_int(S['crosscheck_hours'])} h: join keys "
         "and hours line up"),
    ]  # fmt: skip
    for i, (big, label) in enumerate(findings):
        y = 1.85 + i * 0.78
        box(s, rx, y, rw, 0.68, fill=CARD)
        text(s, rx + 0.15, y, 1.95, 0.68, big, size=18, bold=True, color=BLUE,
             anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
        text(s, rx + 2.1, y, rw - 2.25, 0.68, label, size=11.5, anchor=MSO_ANCHOR.MIDDLE)
    text(s, rx, 4.28, rw, 0.4, "Not built yet, and the plan to Dec 11", size=16, bold=True,
         color=BLUE)  # fmt: skip
    plan = [
        ("Nov 18 – 25", "Databricks volume + Auto Loader, availableNow MERGE into Silver; "
                        "history backfill to GCS"),
        ("Nov 26 – Dec 4", "Gold metrics, Cloud SQL SCD2, Snowflake star with reconciliation, "
                           "weather join (Q2)"),
        ("Dec 5 – 11", "Streamlit + Claude over MCP, live alert panel (Q4), record and tear "
                       "down; Q3 is the trim"),
    ]  # fmt: skip
    for i, (when, what) in enumerate(plan):
        y = 4.72 + i * 0.73
        box(s, rx, y, rw, 0.64, fill=NAVY)
        text(s, rx + 0.15, y, 1.55, 0.64, when, size=13, bold=True, color=AMBER,
             anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
        text(s, rx + 1.7, y, rw - 1.85, 0.64, what, size=11.5, color=WHITE,
             anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
    s.notes_slide.notes_text_frame.text = (
        f"First results from real data. New York's forecast misses {sys_mape:.1f} percent "
        f"system-wide but up to {zone_mape[worst_zone]:.0f} percent in "
        f"{ZONE_NAMES[worst_zone]}: zone errors cancel in the total, so alerts belong at the "
        f"zone. A surprise: {n_suspect} operators look terrible only because of reporting errors, "
        "so we flag them instead of ranking them. And EIA's copy of New York matches NYISO's own "
        f"load within {abs(S['crosscheck_actual_diff_pct_median']):.2f} percent, which proves our "
        "join keys. Next: the Databricks stream into Silver this week, then the warehouse and "
        "weather, and the live alert panel by December 11. Thank you."
    )
    footer(s, 3)
    if presenter:
        backup_data_sources(prs.slides.add_slide(blank), lag_min)
    return prs


def backup_data_sources(s, lag_min: int) -> None:
    """Hidden slide 4: answers to the data-source questions we expect in Q&A."""
    s._element.set("show", "0")  # hidden: skipped in the slide show, reachable by "4 + Enter"
    bg(s, WHITE)
    text(s, 0.6, 0.18, 12.1, 0.35, "Backup  ·  hidden, shown only if asked", size=13,
         bold=True, color=BLUE)  # fmt: skip
    title(s, "Data-source questions we expect, with our answers")
    eia_lag_min = round((ST.get("eia_lag_seconds_median") or 0) / 60)
    cross = abs(S["crosscheck_actual_diff_pct_median"])
    qa = [
        ("Why two load sources?",
         f"EIA-930 covers every BA that publishes a forecast (~{S['eia_bas_with_forecast']}), "
         "2015 → now: Q1 and Q2. NYISO adds zone and node detail plus prices: Q3, Q4 and the "
         f"volume. They agree: EIA's NYIS = NYISO's load within {cross:.2f}% over "
         f"{fmt_int(S['crosscheck_hours'])} h."),
        ("Is it really big data?",
         "NYISO 5-min node prices since Jan 2005: 261 monthly zips, 12.0 GB zipped, ~63 GB raw, "
         "~1 B rows (Sep 2026 alone: 6.58 M rows). Plus 3.7 GB of EIA-930 history and two live "
         "streams."),
        ("Is polling every 5 min streaming?",
         "Poll → file + Pub/Sub event → Databricks Structured Streaming, checkpointed, "
         "trigger(availableNow) every ~5 min. Same pattern as the course's CTA Train Tracker; "
         "the TA and instructor confirmed it counts."),
        ("Is a value final when we first see it?",
         "No. EIA revises after posting and NYISO posts look-ahead prices that change later. "
         "We key on (entity, interval), MERGE so the latest revision wins, land each new version "
         "as its own content-hashed file, and re-read EIA's last 48 h."),
        ("How fresh is the live data?",
         f"Measured by the stream itself: NYISO 5-min load arrives ~{lag_min} min after real "
         f"time; the newest EIA-930 hour is ~{eia_lag_min} min old when we poll. Fine for an "
         "alert panel, not for dispatch."),
        ("Missing values and outliers?",
         f"EIA-930: {S['eia_demand_null_pct']:.1f}% blank demand cells, "
         f"{fmt_int(S['eia_outlier_rows_gt50pct'])} hourly outliers (>50% off); EIA's imputed "
         f"columns sit beside the raw ones. {n_suspect} BAs with persistent >10% bias are "
         "reporting artefacts: flagged, not ranked."),
        ("Time zones and DST?",
         "NYISO names files by Eastern date and Cloud Run runs in UTC, so dates are built in "
         "America/New_York. The EST/EDT column resolves the repeated 1 AM on Nov 1; keys are "
         "stored in UTC. A normal day has ~292 timestamps: 288 + off-grid readings."),
        ("How does weather map to a BA?",
         "Each BA gets weather points weighted by Census city population (BRIDGE_BA_WEATHER, "
         "SCD2). Actuals come from ERA5; archived forecasts only exist from 2021, so Q2 covers "
         "2021–2026 while Q1 covers 2015–2026."),
        ("Can we use and share this data?",
         "EIA and NWS: public domain. Open-Meteo: CC BY 4.0, non-commercial tier. NYISO: public "
         "but unlicensed, so academic use with attribution; raw files stay in our private "
         "bucket, never in GitHub."),
    ]  # fmt: skip
    cw, chh, gap = 3.95, 1.75, 0.14
    for i, (q, a) in enumerate(qa):
        x, y = 0.6 + (i % 3) * (cw + gap), 1.42 + (i // 3) * (chh + 0.1)
        box(s, x, y, cw, chh, fill=CARD)
        text(s, x + 0.2, y + 0.1, cw - 0.4, 0.35, q, size=14, bold=True, color=BLUE)
        text(s, x + 0.2, y + 0.47, cw - 0.4, chh - 0.52, a, size=11.5)
    s.notes_slide.notes_text_frame.text = (
        "Backup slide, hidden. Jump here only if the professor asks about the data sources: "
        "during the slide show, type 4 and press Enter; type 3 and Enter to go back."
    )
    footer(s, 4)


if __name__ == "__main__":
    OUT.parent.mkdir(parents=True, exist_ok=True)
    build().save(OUT)
    build(presenter=True).save(OUT_PRESENTER)
    print(OUT)
    print(OUT_PRESENTER)
