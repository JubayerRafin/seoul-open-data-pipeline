"""End to end on synthetic data: load, dbt build (models + data tests), publish, query."""

from datetime import date

import duckdb
import pytest

from seoul_pipeline import faults, landing, pipeline, queries
from seoul_pipeline.dbt_runner import DbtFailed
from seoul_pipeline.sources import synthetic

pytestmark = pytest.mark.dbt


def q(path, sql):
    with duckdb.connect(str(path), read_only=True) as con:
        return con.execute(sql).fetchall()


def test_build_passes_and_publishes(built_settings):
    s = built_settings
    assert s.serving_path.exists()
    rows = q(s.serving_path, "select count(*), count(distinct service_date) from marts.fct_station_daily")[0]
    assert rows == (70 * 600, 70)
    statuses = dict(
        q(
            s.serving_path,
            """
        select status, count(*) from ops.dbt_results
        where invocation_id = (select invocation_id from ops.dbt_results order by run_started_at desc limit 1)
        group by 1""",
        )
    )
    assert set(statuses) <= {"success", "pass"}, statuses


def test_holidays_are_labelled(built_settings):
    (day_type,) = q(built_settings.serving_path, "select day_type from marts.dim_date where date_day = '2025-10-06'")[0]
    assert day_type == "holiday"  # Chuseok 2025


def test_every_dashboard_query_runs(built_settings):
    with duckdb.connect(str(built_settings.serving_path), read_only=True) as con:
        last = queries.latest_date(con)
        assert last == date(2025, 11, 9)
        start = date(2025, 9, 1)
        assert len(queries.kpis(con, last)) == 1
        assert len(queries.daily_trend(con, start, last)) == 70
        assert not queries.line_totals(con, start, last).empty
        assert len(queries.top_stations(con, 10)) == 10
        label = queries.station_list(con)[0]
        assert not queries.station_history(con, label, start, last).empty
        assert not queries.day_type_profile(con).empty
        queries.anomalies(con, start)
        assert not queries.load_audit(con).empty
        assert not queries.latest_dbt_results(con).empty


@pytest.fixture
def small_settings(settings):
    pipeline.backfill(date(2025, 9, 1), date(2025, 10, 31), "synthetic", settings)
    return settings


def load_fault(settings, use_date, fault):
    ex = fault(synthetic.generate_day(use_date))
    pipeline.validate_and_load(landing.write_partition(settings.landing_dir, ex), settings)


def test_incremental_picks_up_a_reloaded_old_day(small_settings):
    s = small_settings
    load_fault(s, date(2025, 10, 1), lambda ex: faults.unit_error(ex, factor=2, n=600))  # every count doubled
    pipeline.build_models(s)
    pipeline.publish_serving(s)
    (total,) = q(s.serving_path, "select boardings from marts.mart_daily_summary where service_date = '2025-10-01'")[0]
    original = sum(r["GTON_TNOPE"] for r in synthetic.generate_day(date(2025, 10, 1)).records)
    assert total == 2 * original


def test_partial_publish_fails_the_build(small_settings):
    load_fault(small_settings, date(2025, 11, 1), faults.partial_publish)
    with pytest.raises(DbtFailed, match="assert_station_count_not_dropping"):
        pipeline.build_models(small_settings)


def test_unknown_line_is_a_warning_not_a_failure(small_settings):
    load_fault(small_settings, date(2025, 11, 1), faults.unknown_line)
    pipeline.build_models(small_settings)  # does not raise
    with duckdb.connect(str(small_settings.warehouse_path), read_only=True) as con:
        warned = con.execute("select count(*) from ops.dbt_results where status = 'warn'").fetchone()[0]
    assert warned >= 1


def test_station_spike_shows_up_as_anomaly(small_settings):
    load_fault(small_settings, date(2025, 11, 1), faults.station_spike)
    pipeline.build_models(small_settings)
    rows = q(
        small_settings.warehouse_path,
        "select station_name, direction from marts.mart_station_anomalies where service_date = '2025-11-01'",
    )
    assert ("종합운동장", "spike") in rows
