"""SQL behind every dashboard panel, kept apart from Streamlit so it can be tested and timed.

Each function takes an open (read-only) DuckDB connection and returns a DataFrame.
"""

from __future__ import annotations

from datetime import date

import duckdb


def latest_date(con: duckdb.DuckDBPyConnection) -> date | None:
    return con.execute("select max(service_date) from marts.mart_daily_summary").fetchone()[0]


def data_sources(con) -> list[str]:
    return [r[0] for r in con.execute("select distinct source from marts.fct_station_daily order by 1").fetchall()]


def kpis(con, day: date):
    return con.execute(
        """
        select s.service_date, s.day_type, s.boardings, s.alightings, s.stations_reporting,
               s.wow_change_pct, s.boardings_7d_avg,
               (select station_name || ' (' || line_name || ')' from marts.fct_station_daily
                where service_date = s.service_date order by total_traffic desc limit 1) as busiest_station
        from marts.mart_daily_summary s where s.service_date = ?
        """,
        [day],
    ).df()


def daily_trend(con, start: date, end: date):
    return con.execute(
        """
        select service_date, day_type, boardings, boardings_7d_avg
        from marts.mart_daily_summary where service_date between ? and ? order by service_date
        """,
        [start, end],
    ).df()


def line_totals(con, start: date, end: date):
    return con.execute(
        """
        select line_name_en, line_group, any_value(line_color) as line_color,
               round(avg(boardings)) as avg_daily_boardings
        from marts.mart_line_daily
        where service_date between ? and ? and day_type = 'weekday'
        group by all order by avg_daily_boardings desc
        """,
        [start, end],
    ).df()


def top_stations(con, limit: int = 15):
    return con.execute(
        """
        select weekday_rank, station_name, line_name_en, avg_weekday_traffic, avg_weekend_traffic,
               weekend_to_weekday_ratio, avg_weekday_net_inflow
        from marts.mart_station_profile order by weekday_rank limit ?
        """,
        [limit],
    ).df()


def station_list(con) -> list[str]:
    return [
        r[0]
        for r in con.execute(
            "select station_name || ' · ' || line_name from marts.dim_station where is_active order by 1"
        ).fetchall()
    ]


def station_history(con, label: str, start: date, end: date):
    station, line = label.split(" · ", 1)
    return con.execute(
        """
        select service_date, day_type, boardings, alightings from marts.fct_station_daily
        where station_name = ? and line_name = ? and service_date between ? and ? order by service_date
        """,
        [station, line, start, end],
    ).df()


def day_type_profile(con):
    return con.execute(
        """
        select d.day_type, d.iso_day_of_week, d.day_name, round(avg(s.boardings)) as avg_boardings, count(*) as days
        from marts.mart_daily_summary s join marts.dim_date d on d.date_day = s.service_date
        group by all order by d.iso_day_of_week, d.day_type
        """
    ).df()


def anomalies(con, since: date):
    return con.execute(
        """
        select service_date, station_name, line_name, day_type, total_traffic, baseline_traffic,
               ratio_to_baseline, direction
        from marts.mart_station_anomalies where service_date >= ?
        order by service_date desc, abs(ln(ratio_to_baseline)) desc
        """,
        [since],
    ).df()


def load_audit(con, limit: int = 30):
    return con.execute(
        """
        select partition_date, source, row_count, status, round(duration_ms) as duration_ms, finished_at
        from ops.load_audit order by finished_at desc limit ?
        """,
        [limit],
    ).df()


def latest_dbt_results(con):
    return con.execute(
        """
        with last as (select invocation_id from ops.dbt_results order by run_started_at desc limit 1)
        select resource_type, status, count(*) as n
        from ops.dbt_results where invocation_id = (select invocation_id from last)
        group by all order by resource_type, status
        """
    ).df()


def failing_dbt_checks(con):
    return con.execute(
        """
        with last as (select invocation_id from ops.dbt_results order by run_started_at desc limit 1)
        select unique_id, status, failures, message from ops.dbt_results
        where invocation_id = (select invocation_id from last) and status not in ('pass', 'success')
        """
    ).df()


ALL_PANELS = (
    "kpis",
    "daily_trend",
    "line_totals",
    "top_stations",
    "station_history",
    "day_type_profile",
    "anomalies",
    "load_audit",
    "latest_dbt_results",
)
