"""Checks the Airflow DAG imports and is wired as designed. Run in the Airflow environment:
pytest -m airflow tests/test_dag.py
"""

import itertools
from pathlib import Path

import pytest

pytestmark = pytest.mark.airflow
DAG_FOLDER = Path(__file__).resolve().parents[1] / "airflow" / "dags"


@pytest.fixture(scope="module")
def dag():
    pytest.importorskip("airflow")
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAG_FOLDER), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    return bag.get_dag("seoul_subway_daily")


def test_tasks_run_in_order(dag):
    order = ["extract_and_land", "validate_and_load", "dbt_build", "publish", "check_freshness"]
    assert set(dag.task_ids) == set(order)
    for upstream, downstream in itertools.pairwise(order):
        assert downstream in dag.get_task(upstream).downstream_task_ids


def test_one_writer_at_a_time(dag):
    assert dag.max_active_runs == 1


def test_retry_policy(dag):
    assert dag.get_task("extract_and_land").retries == 6  # waits for late publishing
    assert dag.get_task("validate_and_load").retries == 0  # bad data does not fix itself


def test_publish_updates_the_serving_asset(dag):
    assert [o.uri for o in dag.get_task("publish").outlets] == ["file:///opt/airflow/data/serving.duckdb"]
