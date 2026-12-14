"""Seoul subway ridership dashboard (Streamlit).

    streamlit run dashboard/app.py

Reads only data/serving.duckdb, the read-only copy the pipeline publishes after each
successful build, so it never blocks or sees a half-finished load.
"""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path

import duckdb
import plotly.express as px
import streamlit as st

from seoul_pipeline import queries
from seoul_pipeline.config import load_settings

st.set_page_config(page_title="Seoul Subway Ridership", page_icon="🚇", layout="wide")
SETTINGS = load_settings()
SERVING = Path(os.environ.get("SERVING_DB", SETTINGS.serving_path))


@st.cache_resource
def _connect(path: str, mtime: float) -> duckdb.DuckDBPyConnection:
    # mtime is part of the cache key: a new publish swaps the file, so we reconnect.
    return duckdb.connect(path, read_only=True)


if not SERVING.exists():
    st.error(f"No serving database at {SERVING}. Run the pipeline first (see the README quick start).")
    st.stop()

con = _connect(str(SERVING), SERVING.stat().st_mtime)
last = queries.latest_date(con)
sources = queries.data_sources(con)

st.title("🚇 Seoul Subway Ridership")
st.caption(f"Daily boardings and alightings per station · Seoul Open Data (OA-12914) · data up to **{last}**")
if "synthetic" in sources:
    st.warning(
        "This copy holds **synthetic demo data** (same schema as the Seoul API, made-up numbers). "
        "Load real data with your API key to see real ridership."
    )

with st.sidebar:
    st.header("Filters")
    days = st.select_slider("Period", options=[28, 56, 91, 182, 365], value=91, format_func=lambda d: f"last {d} days")
    start, end = last - timedelta(days=days - 1), last
    st.caption(f"{start} → {end}")
    st.caption(f"Sources in this copy: {', '.join(sources)}")

k = queries.kpis(con, last).iloc[0]
c1, c2, c3, c4 = st.columns(4)
c1.metric(
    f"Boardings on {last} ({k.day_type})",
    f"{int(k.boardings):,}",
    None if k.wow_change_pct is None else f"{k.wow_change_pct:+.1f}% vs last week",
)
c2.metric("7-day average boardings", f"{int(k.boardings_7d_avg):,}")
c3.metric("Stations reporting", int(k.stations_reporting))
c4.metric("Busiest station", k.busiest_station)

overview, lines, stations, unusual, quality = st.tabs(["Overview", "Lines", "Stations", "Unusual days", "Data quality"])

with overview:
    trend = queries.daily_trend(con, start, end)
    fig = px.line(
        trend,
        x="service_date",
        y=["boardings", "boardings_7d_avg"],
        labels={"value": "boardings", "service_date": ""},
        title="Daily boardings, whole network",
    )
    st.plotly_chart(fig, width="stretch")
    prof = queries.day_type_profile(con)
    st.plotly_chart(
        px.bar(
            prof,
            x="day_name",
            y="avg_boardings",
            color="day_type",
            barmode="group",
            title="Average boardings by day of week and day type",
        ),
        width="stretch",
    )

with lines:
    lt = queries.line_totals(con, start, end)
    fig = px.bar(
        lt,
        x="avg_daily_boardings",
        y="line_name_en",
        orientation="h",
        color="line_name_en",
        color_discrete_map=dict(zip(lt.line_name_en, lt.line_color, strict=False)),
        title="Average weekday boardings per line",
    )
    fig.update_layout(showlegend=False, yaxis={"categoryorder": "total ascending"}, height=600)
    st.plotly_chart(fig, width="stretch")

with stations:
    st.subheader("Busiest stations (last 90 days, weekdays)")
    st.dataframe(queries.top_stations(con), hide_index=True, width="stretch")
    options = queries.station_list(con)
    default = next((i for i, s in enumerate(options) if s.startswith("강남 ·")), 0)
    choice = st.selectbox("Station", options, index=default)
    hist = queries.station_history(con, choice, start, end)
    st.plotly_chart(px.line(hist, x="service_date", y=["boardings", "alightings"], title=choice), width="stretch")

with unusual:
    st.subheader("Station-days far from that station's normal")
    st.caption("Compared with the median of the same station on the same day type over the previous 56 days.")
    st.dataframe(queries.anomalies(con, start), hide_index=True, width="stretch")

with quality:
    st.subheader("Last dbt build")
    st.dataframe(queries.latest_dbt_results(con), hide_index=True)
    failing = queries.failing_dbt_checks(con)
    if failing.empty:
        st.success("All models built and all data tests passed.")
    else:
        st.dataframe(failing, hide_index=True, width="stretch")
    st.subheader("Recent loads (raw data contract)")
    st.dataframe(queries.load_audit(con), hide_index=True, width="stretch")
