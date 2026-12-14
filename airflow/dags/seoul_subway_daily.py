"""Daily Seoul subway ridership pipeline.

One run loads one service day. Seoul publishes each day about three days later, so
the run that fires on 2025-12-04 loads 2025-12-01 (see SEOUL_LAG_DAYS).

    extract_and_land -> validate_and_load -> dbt_build -> publish -> check_freshness

All logic lives in the seoul_pipeline package; this file only says what runs in
which order, how often, and how failures are retried:

* extract retries hourly for six hours: the day may simply not be published yet.
* a contract violation fails immediately with no retry: bad data does not fix
  itself, a person has to look at the quarantined partition.
* max_active_runs=1: DuckDB allows one writer, so backfill runs go one at a time.

Trigger with config to load a specific day or use synthetic data, e.g.
    {"target_date": "2025-11-03", "source": "synthetic"}
"""

from __future__ import annotations

import os
from datetime import date, timedelta

import pendulum
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.sdk import Asset, dag, get_current_context, task

from seoul_pipeline import pipeline
from seoul_pipeline.config import load_settings
from seoul_pipeline.contracts import ContractViolation

LOCAL_TZ = pendulum.timezone("Asia/Seoul")
SERVING_DB = Asset("file:///opt/airflow/data/serving.duckdb", extra={"layer": "serving"})


def _target_date() -> date:
    context = get_current_context()
    params = context["params"]
    if params.get("target_date"):
        return date.fromisoformat(params["target_date"])
    run_day = context["logical_date"].in_timezone(LOCAL_TZ).date()
    return pipeline.target_date_for(run_day, load_settings().lag_days)


@dag(
    dag_id="seoul_subway_daily",
    description="Seoul daily subway ridership: extract, validate, load, dbt build, publish",
    schedule=os.environ.get("PIPELINE_SCHEDULE", "0 7 * * *"),
    start_date=pendulum.parse(os.environ.get("PIPELINE_START_DATE", "2025-01-01"), tz=LOCAL_TZ),
    catchup=os.environ.get("PIPELINE_CATCHUP", "true").lower() == "true",
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 2, "retry_delay": timedelta(minutes=5)},
    params={"source": os.environ.get("PIPELINE_SOURCE", "api"), "target_date": ""},
    tags=["seoul", "subway", "duckdb", "dbt"],
    doc_md=__doc__,
)
def seoul_subway_daily():
    @task(retries=6, retry_delay=timedelta(hours=1))
    def extract_and_land() -> str:
        use_date = _target_date()
        source = get_current_context()["params"]["source"]
        return str(pipeline.extract_and_land(use_date, source, load_settings()))

    @task(retries=0)
    def validate_and_load(partition: str) -> dict:
        try:
            report = pipeline.validate_and_load(partition, load_settings())
        except ContractViolation as exc:
            raise AirflowFailException(str(exc)) from exc
        return {
            "use_date": report.use_date.isoformat(),
            "rows": report.row_count,
            "warnings": [c.name for c in report.warnings],
        }

    @task(retries=1)
    def dbt_build(loaded: dict) -> dict:
        pipeline.build_models(load_settings())
        return loaded

    @task(outlets=[SERVING_DB])
    def publish(built: dict) -> str:
        return str(pipeline.publish_serving(load_settings()))

    @task(retries=0)
    def check_freshness(_: str) -> None:
        """Fails when the newest service day is older than dbt's error_after (7 days).

        Only meaningful for today's run: during a backfill of old days the data is
        old by definition, so the check is skipped.
        """
        logical = get_current_context()["logical_date"]
        if pendulum.now("UTC").diff(logical).in_days() > 1:
            raise AirflowSkipException("backfill run: freshness is checked only on current runs")
        pipeline.check_freshness(load_settings())

    check_freshness(publish(dbt_build(validate_and_load(extract_and_land()))))


seoul_subway_daily()
