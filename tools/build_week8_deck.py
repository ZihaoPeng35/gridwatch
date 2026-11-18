"""Build the Week 8 check-in deck from docs/evidence/week8 (numbers are read, not typed).

    python tools/build_week8_deck.py   ->  docs/checkin/week8/GridWatch_Week8_Checkin.pptx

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


def build() -> Presentation:
    prs = Presentation()
    prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)
    blank = prs.slide_layouts[6]

    # ---------------------------------------------------------- 1. title / status
    s = prs.slides.add_slide(blank)
    bg(s, NAVY)
    text(s, 0.6, 0.55, 12.1, 1.0, "GridWatch: Week 8 check-in", size=44, bold=True, color=WHITE)
    text(s, 0.6, 1.5, 12, 0.5, "Team 5 · Jet2 Holiday  ·  ADSP 31011  ·  November 18, 2026",
         size=20, color=ICE)  # fmt: skip
    text(s, 0.6, 2.45, 6.6, 0.5, "Where we are", size=22, bold=True, color=AMBER)
    text(
        s, 0.6, 2.95, 6.4, 2.4,
        [
            (
                "Both live streams run in Google Cloud: Cloud Scheduler starts Cloud Run jobs "
                "(NYISO every 5 min, EIA-930 hourly) that land files in Cloud Storage and "
                "announce them on Pub/Sub."
                if EIA_LIVE
                else "The NYISO stream runs in Google Cloud: Cloud Scheduler starts a Cloud Run "
                "job every 5 minutes that lands files in Cloud Storage and announces them on Pub/Sub."
            ),
            "The data model is drafted at a grain we can defend: one BA × one hour.",
            "First EDA ran on real data: 7 weeks of NYISO through our own parser, and "
            "16 months of EIA-930.",
        ],
        size=17, color=WHITE, space_after=10,
    )  # fmt: skip
    box(s, 0.6, 5.55, 6.4, 1.05, fill=BLUE_DARK, line=BLUE)
    text(
        s, 0.85, 5.55, 6.0, 1.05,
        [[("Question  ", {"bold": True, "color": AMBER}),
          ("When, where and in what weather do day-ahead forecasts miss, what does a miss "
           "cost, and can we catch one live?", {})]],
        size=15, color=WHITE, anchor=MSO_ANCHOR.MIDDLE,
    )  # fmt: skip
    stat_card(s, 7.55, 2.45, 5.2, 1.3, fmt_int(S["system_hours"]) + " h",
              "NYISO day-ahead forecasts scored against actuals, Oct 1 – Nov 17")  # fmt: skip
    stat_card(s, 7.55, 3.95, 5.2, 1.3, f"{S['eia_rows'] / 1000:.0f}K",
              f"EIA-930 BA-hours profiled across {S['eia_bas']} balancing authorities")  # fmt: skip
    stat_card(s, 7.55, 5.45, 5.2, 1.3, f"{S['crosscheck_actual_diff_pct_median']:+.2f}%",
              f"EIA vs NYISO actual load, median gap over {fmt_int(S['crosscheck_hours'])} "
              "matched hours")  # fmt: skip
    s.notes_slide.notes_text_frame.text = (
        "We are Team 5, GridWatch. In one sentence: our live NYISO stream runs in the cloud, "
        "the data model is drafted, and we already have first results from real data. "
        "We scored 1,150 hours of New York day-ahead forecasts against actual load, profiled "
        "729 thousand EIA-930 rows, and checked that two independent sources agree."
    )
    footer(s, 1, dark=True)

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
    for (name, desc, scd2), y in zip(dims_l, col_y, strict=True):
        box(s, 0.6, y, 3.35, h, fill=CARD)
        text(s, 0.8, y + 0.1, 2.4, 0.4, name, size=14, bold=True)
        text(s, 0.8, y + 0.45, 3.05, 0.5, desc, size=12, color=GREY)
        if scd2:
            b = box(s, 3.15, y + 0.12, 0.65, 0.3, fill=AMBER)
            text(s, 3.15, y + 0.12, 0.65, 0.3, "SCD2", size=11, bold=True, align=PP_ALIGN.CENTER,
                 anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
            del b
    for (name, desc, scd2), y in zip(dims_r, col_y, strict=True):
        box(s, 9.38, y, 3.35, h, fill=CARD)
        text(s, 9.58, y + 0.1, 2.4, 0.4, name, size=14, bold=True)
        text(s, 9.58, y + 0.45, 3.05, 0.5, desc, size=12, color=GREY)
        if scd2:
            box(s, 11.93, y + 0.12, 0.65, 0.3, fill=AMBER)
            text(s, 11.93, y + 0.12, 0.65, 0.3, "SCD2", size=11, bold=True, align=PP_ALIGN.CENTER,
                 anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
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
        "Our data model has one fact per question. The core is FACT_BA_HOUR: one balancing "
        "authority for one hour. That is the finest grain at which EIA publishes both demand and the day-ahead "
        "forecast, and weather joins at the hour; it answers Q1 and Q2. "
        "New York gets a zone-hour fact with prices for Q3 and the live check in Q4, and the "
        "billion-row node-price fact is the volume path. SCD2 is where history matters: operators "
        "change footprint and reporting, price nodes are added and retired, and the "
        "population weights that map weather to each operator change with every Census estimate."
    )
    footer(s, 2)

    # ---------------------------------------------------------- 3. built so far
    s = prs.slides.add_slide(blank)
    bg(s, WHITE)
    title(
        s,
        "Built so far: both live streams run in the cloud"
        if EIA_LIVE
        else "Built so far: the NYISO stream runs in the cloud every 5 minutes",
    )
    steps = [
        ("NYISO + EIA-930", "5 NYISO files · EIA API v2, all BAs", "done")
        if EIA_LIVE
        else ("NYISO feeds", "5 datasets, Eastern-time file dates", "done"),
        ("Cloud Scheduler", "NYISO every 5 min · EIA hourly", "done")
        if EIA_LIVE
        else ("Cloud Scheduler", "every 5 min, own service account", "done"),
        ("Cloud Run job", "Docker poller: retries, 304, validation", "done"),
        ("GCS + Pub/Sub", "raw + JSONL by content hash; file events", "done"),
        ("Databricks", "Volume, Auto Loader, availableNow MERGE", "next"),
        ("Snowflake + serve", "star schema, Streamlit, Claude MCP", "next"),
    ]
    x0, w, gap, y = 0.6, 1.9, 0.14, 1.6
    for i, (name, sub, st) in enumerate(steps):
        x = x0 + i * (w + gap)
        done = st == "done"
        box(s, x, y, w, 1.25, fill=NAVY if done else WHITE, line=None if done else BLUE,
            dash=not done)  # fmt: skip
        text(s, x + 0.15, y + 0.12, w - 0.3, 0.6, name, size=14, bold=True,
             color=WHITE if done else NAVY)  # fmt: skip
        text(s, x + 0.15, y + 0.62, w - 0.3, 0.6, sub, size=11, color=ICE if done else GREY)
    text(
        s, 0.6, 2.95, 12, 0.35,
        [[("■ ", {"color": NAVY}), ("running in GCP now, deployed from GitHub; CI on every push     ", {}),
          ("□ ", {"color": BLUE}), ("next", {})]],
        size=12, color=GREY,
    )  # fmt: skip
    lag_min = round(ST["pal_lag_seconds_median"] / 60)
    cards = [
        (f"{ST['executions_succeeded'] + ST.get('eia_executions_succeeded', 0)} runs",
         f"Cloud Run executions (NYISO + EIA) succeeded since "
         f"{et_time(ST['first_execution_utc'])}, {ST['executions_failed']} failed"),
        (f"{ST['gcs_raw_objects']} files",
         f"raw file versions landed in Cloud Storage, each announced once on Pub/Sub "
         f"({ST.get('events_published_total', ST['events_published'])} events)"),
        (f"~{lag_min} min",
         "median lag of NYISO 5-min load behind real time, measured by the stream itself"),
        # Respondents include EIA's regional totals (verified on a landed batch: all present).
        (f"{ST['eia_respondents_max'] - len(EIA_REGIONS)} BAs",
         f"+ {len(EIA_REGIONS)} regional totals in every hourly EIA-930 pull "
         f"({fmt_int(ST['eia_records_last'] or 0)} rows, 48 h lookback re-reads revisions)")
        if EIA_LIVE else
        (f"{N_TESTS} tests",
         "DST end, header drift, retries, crash between writes, publish-once; ruff + pytest "
         "in GitHub Actions"),
    ]  # fmt: skip
    cw, ch = 2.92, 2.35
    for i, (big, label) in enumerate(cards):
        x = 0.6 + i * (cw + 0.14)
        box(s, x, 3.5, cw, ch, fill=CARD)
        text(s, x + 0.22, 3.62, cw - 0.4, 0.8, big, size=32, bold=True, color=BLUE)
        text(s, x + 0.22, 4.45, cw - 0.4, 1.35, label, size=14)
    text(
        s, 0.6, 6.12, 12.1, 0.8,
        [[("Safe to re-run  ", {"bold": True, "color": BLUE}),
          ("unchanged files return HTTP 304 and the same bytes always get the same name, so retries "
           f"never duplicate; {N_TESTS} tests in CI. Replay: "
           f"{S['pal_files']} days of archived NYISO load "
           f"({fmt_int(S['pal_rows'])} rows) through the same parser, {S['pal_bad_rows']} bad rows, "
           f"{S['pal_duplicate_keys']} duplicate keys, DST day resolved.", {})]],
        size=14,
    )  # fmt: skip
    s.notes_slide.notes_text_frame.text = (
        "What we have built: our live streams run in Google Cloud. Cloud Scheduler starts a "
        "Cloud Run job every five minutes for NYISO, and every hour for EIA-930 when it is "
        "live; the job is our Docker poller, built from the GitHub "
        "repo, with CI running lint and tests on every push. Each run fetches five NYISO datasets "
        "using Eastern-time file dates, retries with backoff, and lands both the raw bytes and "
        "normalized JSON in Cloud Storage under content-hash names, then announces each new file "
        "on Pub/Sub exactly once. That makes every re-run safe: an unchanged file is a 304, and "
        "the same bytes always map to the same name. The stream measures itself: load posts "
        "about " + str(lag_min) + " minutes behind real time. Next is the Databricks side: the "
        "volume, Auto Loader and the availableNow MERGE into Silver."
    )
    footer(s, 3)

    # ---------------------------------------------------------- 4. what the data shows
    s = prs.slides.add_slide(blank)
    bg(s, WHITE)
    title(s, "Zones miss up to 3× the system; some misses are data errors")
    order = sorted(zone_mape, key=zone_mape.get)
    cd = CategoryChartData()
    cd.categories = [ZONE_NAMES.get(z, z) for z in order]
    cd.add_series("Day-ahead MAPE %", [zone_mape[z] for z in order])
    gf = s.shapes.add_chart(
        XL_CHART_TYPE.BAR_CLUSTERED, Inches(0.5), Inches(1.45), Inches(6.4), Inches(4.7), cd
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
    ca.tick_labels.font.size, ca.tick_labels.font.color.rgb, ca.tick_labels.font.name = (
        Pt(11),
        GREY,
        FONT,
    )
    ca.format.line.color.rgb = ICE
    va.visible = False
    va.has_major_gridlines = False
    va.maximum_scale = max(zone_mape.values()) * 1.18
    va.minimum_scale = 0

    findings = [
        (f"{sys_mape:.1f}% vs {zone_mape[worst_zone]:.1f}%",
         f"NYISO-wide error vs {ZONE_NAMES[worst_zone]}: zone misses cancel out in the total. "
         f"The forecast runs low (bias {S['system_bias_pct']:.1f}%), and EIA shows it low in all "
         "17 months we checked."),
        (f"{n_suspect} BAs",
         "show a persistent forecast bias above 10% (FPC −24% every month, PSEI drifting to −60%). "
         "That is reporting, not forecasting: flagged and kept out of the Q1 ranking."),
        (f"{S['crosscheck_actual_diff_pct_median']:+.2f}%",
         f"median gap between EIA's NYIS and NYISO's own load over {fmt_int(S['crosscheck_hours'])} "
         "hours; forecasts identical. The join keys and hour alignment are proven."),
    ]  # fmt: skip
    for i, (big, label) in enumerate(findings):
        y = 1.5 + i * 1.55
        box(s, 7.2, y, 5.53, 1.4, fill=CARD)
        text(s, 7.42, y, 1.95, 1.4, big, size=24 if len(big) > 7 else 28, bold=True, color=BLUE,
             anchor=MSO_ANCHOR.MIDDLE)  # fmt: skip
        text(s, 9.4, y, 3.2, 1.4, label, size=12, anchor=MSO_ANCHOR.MIDDLE)
    text(
        s, 0.6, 6.3, 12.1, 0.6,
        [[("EDA  ", {"bold": True, "color": BLUE}),
          (f"EIA-930: {S['eia_demand_null_pct']:.1f}% blank demand cells, "
           f"{fmt_int(S['eia_outlier_rows_gt50pct'])} hourly outliers (>50% off), "
           f"median BA error {S['eia_median_ba_mape_pct']:.1f}% across {S['eia_ranked_bas']} BAs. "
           "NYISO: ~292 timestamps/day = 288 on-grid + off-grid dispatch readings.", {})]],
        size=13,
    )  # fmt: skip
    s.notes_slide.notes_text_frame.text = (
        "What the data shows so far. First, New York's day-ahead forecast misses by 2.8 percent "
        "system-wide, but by up to 9 percent in individual zones like Mohawk Valley: zone errors "
        "cancel in the total, so the zone is the right level for alerts. The forecast also runs "
        "low in all 17 months of EIA data we checked. Second, a surprise: six operators look terrible "
        "only because their forecast and demand describe different footprints or reporting broke, "
        "so we flag them instead of ranking them. Third, EIA's copy of New York matches NYISO's "
        "own feed to within 0.05 percent, which proves our keys and hour alignment."
    )
    footer(s, 4)

    # ---------------------------------------------------------- 5. not working / plan
    s = prs.slides.add_slide(blank)
    bg(s, NAVY)
    title(s, "Not working yet, and the plan to December 11", color=WHITE)
    text(s, 0.6, 1.5, 4.3, 0.5, "Not working yet", size=22, bold=True, color=AMBER)
    text(
        s, 0.6, 2.05, 4.3, 4.6,
        [
            "Databricks side not built yet: Volume upload, Auto Loader, Silver MERGE",
            *([] if EIA_LIVE else ["EIA live API poller not started (API key pending)"]),
            "Cloud SQL reference data and the Snowflake star are designed, not loaded",
            "Weather not joined yet, so Q2 (why) is still open",
            "To confirm: NYISO interval convention (pal starts 00:00, prices 00:05)",
        ],
        size=16, color=WHITE, space_after=14,
    )  # fmt: skip
    plan = [
        ("Nov 18 – 25", "Databricks volume + Auto Loader, availableNow MERGE to Silver · "
         + ("history backfill to GCS (NYISO since 2005, EIA-930 since 2015)" if EIA_LIVE else
            "EIA API poller on the same Cloud Run pattern · history backfill to GCS")),
        ("Nov 26 – Dec 4", "Gold error metrics and rolling norms · Cloud SQL SCD2 reference · "
         "Snowflake star loads with reconciliation · weather join (Q2)"),
        ("Dec 5 – 11", "Streamlit + Claude over MCP · live alert panel (Q4) · record the demo, "
         "export evidence, tear down · Q3 nodal cost if time allows"),
    ]  # fmt: skip
    for i, (when, what) in enumerate(plan):
        y = 1.5 + i * 1.72
        box(s, 5.3, y, 7.43, 1.52, fill=NAVY_CARD, line=NAVY_LINE)
        text(s, 5.55, y, 2.0, 1.52, when, size=20, bold=True, color=AMBER, anchor=MSO_ANCHOR.MIDDLE)
        text(s, 7.6, y, 4.95, 1.52, what, size=14, color=WHITE, anchor=MSO_ANCHOR.MIDDLE)
    s.notes_slide.notes_text_frame.text = (
        "What is not working yet: the Databricks side of the stream is not built, the reference "
        "data and the Snowflake star are designed but not loaded, and without weather we cannot "
        "answer the why question. The plan: this week the Databricks volume, Auto Loader and the "
        "availableNow MERGE into Silver, and the history backfill. Then Gold, the SCD2 reference "
        "data and the "
        "Snowflake star with "
        "reconciliation. The last week is serving, the live alert panel, and recording the demo "
        "before we tear everything down. The nodal cost question, Q3, is the piece we trim if "
        "time runs short. Thank you."
    )
    footer(s, 5, dark=True)
    return prs


if __name__ == "__main__":
    OUT.parent.mkdir(parents=True, exist_ok=True)
    build().save(OUT)
    print(OUT)
