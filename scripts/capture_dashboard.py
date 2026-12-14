"""Takes screenshots of every dashboard tab for the README (needs a browser, so run it on your laptop).

pip install playwright && playwright install chromium
streamlit run dashboard/app.py &          # in another terminal
python scripts/capture_dashboard.py       # writes docs/images/dashboard_<tab>.png
"""

from __future__ import annotations

import argparse
from pathlib import Path

from playwright.sync_api import sync_playwright

OUT = Path(__file__).resolve().parents[1] / "docs" / "images"
TABS = ["Overview", "Lines", "Stations", "Unusual days", "Data quality"]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://localhost:8501")
    args = parser.parse_args()
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1400, "height": 1000}, device_scale_factor=1.5)
        page.goto(args.url)
        page.get_by_text("Seoul Subway Ridership").first.wait_for(timeout=60_000)
        for tab in TABS:
            page.get_by_role("tab", name=tab).click()
            page.wait_for_timeout(2500)  # let the charts draw
            name = tab.lower().replace(" ", "_")
            page.screenshot(path=str(OUT / f"dashboard_{name}.png"), full_page=True)
            print(f"saved dashboard_{name}.png")
        browser.close()


if __name__ == "__main__":
    main()
