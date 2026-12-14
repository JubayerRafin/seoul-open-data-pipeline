"""Renders the README demo images from the serving database.

The charts use the same queries as the dashboard panels. When the data is synthetic,
every image says so in its corner.

    python scripts/render_demo_assets.py              # reads data/serving.duckdb, writes docs/images/
"""

from __future__ import annotations

import argparse
from datetime import timedelta
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager

from seoul_pipeline import queries
from seoul_pipeline.config import load_settings

OUT = Path(__file__).resolve().parents[1] / "docs" / "images"
BG, PANEL, TEXT, MUTED, ACCENT, ACCENT2 = "#0B1220", "#111C33", "#E2E8F0", "#94A3B8", "#22D3EE", "#3B82F6"
KOREAN_FONTS = ["Malgun Gothic", "AppleGothic", "NanumGothic", "Noto Sans CJK KR", "WenQuanYi Zen Hei"]


def setup_style() -> None:
    available = {f.name for f in font_manager.fontManager.ttflist}
    korean = next((f for f in KOREAN_FONTS if f in available), None)
    plt.rcParams.update(
        {
            "figure.facecolor": BG,
            "axes.facecolor": PANEL,
            "axes.edgecolor": "#1E293B",
            "axes.labelcolor": MUTED,
            "xtick.color": MUTED,
            "ytick.color": MUTED,
            "text.color": TEXT,
            "grid.color": "#1E293B",
            "axes.titleweight": "bold",
            "axes.titlesize": 13,
            "font.size": 10,
            "font.family": ["DejaVu Sans"] + ([korean] if korean else []),
        }
    )


def stamp(fig, synthetic: bool) -> None:
    label = "Synthetic demo data (same schema as the Seoul API)" if synthetic else "Source: Seoul Open Data, OA-12914"
    fig.text(0.99, 0.01, label, ha="right", va="bottom", fontsize=8, color=MUTED)


def millions(x, _):
    return f"{x / 1e6:.1f}M"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", type=Path, default=load_settings().serving_path)
    args = parser.parse_args()
    setup_style()
    OUT.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(args.db), read_only=True)
    synthetic = "synthetic" in queries.data_sources(con)
    last = queries.latest_date(con)
    start = last - timedelta(days=181)

    trend = queries.daily_trend(con, start, last)
    fig, ax = plt.subplots(figsize=(11, 4.2))
    ax.plot(trend.service_date, trend.boardings, color=ACCENT2, lw=1, alpha=0.8, label="daily boardings")
    ax.plot(trend.service_date, trend.boardings_7d_avg, color=ACCENT, lw=2.4, label="7-day average")
    hol = trend[trend.day_type == "holiday"]
    ax.scatter(hol.service_date, hol.boardings, color="#F59E0B", s=22, zorder=3, label="public holiday")
    ax.yaxis.set_major_formatter(millions)
    ax.grid(axis="y")
    ax.set_axisbelow(True)
    ax.set_title("Daily boardings, whole Seoul subway network")
    ax.legend(facecolor=PANEL, edgecolor="#1E293B", loc="lower left")
    stamp(fig, synthetic)
    fig.tight_layout()
    fig.savefig(OUT / "daily_trend.png", dpi=130)

    lines = queries.line_totals(con, last - timedelta(days=90), last).head(12).iloc[::-1]
    fig, ax = plt.subplots(figsize=(11, 4.8))
    ax.barh(lines.line_name_en, lines.avg_daily_boardings, color=lines.line_color)
    ax.xaxis.set_major_formatter(millions)
    ax.grid(axis="x")
    ax.set_axisbelow(True)
    ax.set_title("Average weekday boardings per line (last 90 days)")
    stamp(fig, synthetic)
    fig.tight_layout()
    fig.savefig(OUT / "line_totals.png", dpi=130)

    prof = queries.day_type_profile(con)
    week = (
        prof[prof.day_type != "holiday"].groupby(["iso_day_of_week", "day_name"], as_index=False).avg_boardings.mean()
    )
    holiday_avg = prof[prof.day_type == "holiday"].avg_boardings.mean()
    fig, ax = plt.subplots(figsize=(11, 4.2))
    colors = [ACCENT2] * 5 + [ACCENT] * 2
    ax.bar(week.day_name, week.avg_boardings, color=colors[: len(week)])
    ax.axhline(holiday_avg, color="#F59E0B", ls="--", lw=1.5, label="average public holiday")
    ax.yaxis.set_major_formatter(millions)
    ax.grid(axis="y")
    ax.set_axisbelow(True)
    ax.set_title("Average boardings by day of week")
    ax.legend(facecolor=PANEL, edgecolor="#1E293B")
    stamp(fig, synthetic)
    fig.tight_layout()
    fig.savefig(OUT / "weekday_profile.png", dpi=130)

    top = queries.top_stations(con, 10).iloc[::-1]
    fig, ax = plt.subplots(figsize=(11, 4.8))
    labels = top.station_name + " · " + top.line_name_en
    ax.barh(labels, top.avg_weekday_traffic, color=ACCENT2, label="weekday")
    ax.barh(labels, top.avg_weekend_traffic, color=ACCENT, height=0.4, label="weekend")
    ax.grid(axis="x")
    ax.set_axisbelow(True)
    ax.set_title("Busiest stations: average daily taps in + out")
    ax.legend(facecolor=PANEL, edgecolor="#1E293B", loc="lower right")
    stamp(fig, synthetic)
    fig.tight_layout()
    fig.savefig(OUT / "top_stations.png", dpi=130)
    print(f"wrote 4 charts to {OUT}")


if __name__ == "__main__":
    main()
