"""Screenshot pages of a running GridWatch app for the final deck (data/deck/screens/*.png).

    .venv/Scripts/python -m streamlit run app/streamlit_app.py --server.port 8517   # with
        SNOWFLAKE_CONNECTION=gridwatch_ro, so the pages show warehouse data
    python tools/app_screenshots.py [--url http://localhost:8517] [page ...]
    python tools/build_final_deck.py        # picks the PNGs up

Needs Playwright (`pip install -e ".[deck]"`); it drives the installed Chrome (channel="chrome"),
so no browser download is needed. Screens stay in data/ (gitignored).
"""

from __future__ import annotations

import argparse
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "data" / "deck" / "screens"
# sidebar label -> (file, text that appears once the page has its data)
PAGES = {
    "Q4 Live panel": ("q4_live.png", "Newest actual"),
    "Pipeline status": ("pipeline.png", "newest source interval"),
    "Q1 Where & when": ("q1_ranking.png", "misses most"),
    "Overview": ("overview.png", "Balancing authorities"),
    "Data checks": ("checks.png", "passed"),
}
HIDE = '[data-testid="stToolbar"],[data-testid="stStatusWidget"]{display:none !important}'


def main() -> int:
    from playwright.sync_api import sync_playwright

    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://localhost:8517")
    ap.add_argument("pages", nargs="*", help=f"sidebar labels (default: all of {list(PAGES)})")
    args = ap.parse_args()
    unknown = [x for x in args.pages if x not in PAGES]
    if unknown:
        ap.error(f"unknown page(s) {unknown}; choose from {list(PAGES)}")
    OUT.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="chrome", headless=True)
        page = browser.new_page(viewport={"width": 1440, "height": 900}, device_scale_factor=2)
        page.goto(args.url, wait_until="networkidle")
        page.get_by_text("Balancing authorities").first.wait_for(timeout=120_000)
        for label in args.pages or PAGES:
            fname, ready = PAGES[label]
            page.locator('[data-testid="stSidebar"]').get_by_text(label, exact=True).click()
            page.get_by_text(ready).first.wait_for(timeout=180_000)
            page.wait_for_timeout(6000)  # let the charts finish drawing
            page.add_style_tag(content=HIDE)
            page.screenshot(path=str(OUT / fname))
            print(OUT / fname)
        browser.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
