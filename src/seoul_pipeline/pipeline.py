"""The pipeline steps as plain functions. Airflow tasks and the CLI both call these.

Keeping the logic here (not inside the DAG file) means every step can be unit
tested without Airflow, and the DAG stays a thin description of order and retries.

    extract -> land -> validate -> load (bronze) -> dbt build -> save dbt results -> publish
"""

from __future__ import annotations

import logging
import os
import shutil
import time
from collections.abc import Iterable
from datetime import date, timedelta
from pathlib import Path

from seoul_pipeline import contracts, landing, warehouse
from seoul_pipeline.config import Settings
from seoul_pipeline.dbt_runner import run_dbt, run_results_path
from seoul_pipeline.publish import publish
from seoul_pipeline.sources import DayExtract, seoul_api, synthetic

log = logging.getLogger(__name__)
SOURCES = ("api", "synthetic")


def target_date_for(run_date: date, lag_days: int) -> date:
    """The day a scheduled run can load: data appears `lag_days` after the fact."""
    return run_date - timedelta(days=lag_days)


def extract(use_date: date, source: str, settings: Settings) -> DayExtract:
    if source == "api":
        return seoul_api.fetch_day(use_date, settings.api_key, settings.api_base_url, settings.page_size)
    if source == "synthetic":
        return synthetic.generate_day(use_date)
    raise ValueError(f"unknown source {source!r}, expected one of {SOURCES}")


def extract_and_land(use_date: date, source: str, settings: Settings) -> Path:
    return landing.write_partition(settings.landing_dir, extract(use_date, source, settings))


def quarantine(partition: Path, settings: Settings) -> Path:
    target = settings.data_dir / "quarantine" / partition.name
    if target.exists():
        shutil.rmtree(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(partition), target)
    return target


def validate_and_load(partition: Path, settings: Settings) -> contracts.ValidationReport:
    """Gate 1. A day that breaks the contract is quarantined and never reaches the warehouse."""
    started = time.perf_counter()
    extract_, _ = landing.read_partition(partition)
    report = contracts.validate(extract_, min_rows=settings.min_rows_per_day)
    with warehouse.connect(settings.warehouse_path) as con:
        if not report.ok:
            warehouse.record_audit(con, report, "rejected", started)
            moved = quarantine(Path(partition), settings)
            log.error("%s -> quarantined at %s", report.summary(), moved)
            raise contracts.ContractViolation(report)
        warehouse.load_partition(con, partition, report)
    log.info(report.summary())
    return report


def build_models(settings: Settings, full_refresh: bool = False) -> None:
    """Gate 2: dbt builds the models and runs every data test, in dependency order."""
    args = ["build"] + (["--full-refresh"] if full_refresh else [])
    try:
        run_dbt(settings, *args)
    finally:  # record results even when a test fails, so the dashboard can show why
        if run_results_path(settings).exists():
            with warehouse.connect(settings.warehouse_path) as con:
                warehouse.save_dbt_results(con, run_results_path(settings))


def check_freshness(settings: Settings) -> None:
    run_dbt(settings, "source", "freshness")


def publish_serving(settings: Settings) -> Path:
    return publish(settings.warehouse_path, settings.serving_path)


def run_day(use_date: date, source: str, settings: Settings) -> contracts.ValidationReport:
    """Everything for one day, in order (what one Airflow DAG run does)."""
    partition = extract_and_land(use_date, source, settings)
    report = validate_and_load(partition, settings)
    build_models(settings)
    publish_serving(settings)
    return report


def daterange(start: date, end: date) -> Iterable[date]:
    day = start
    while day <= end:
        yield day
        day += timedelta(days=1)


def backfill(start: date, end: date, source: str, settings: Settings) -> dict:
    """Load many days, then build once. Far faster than one dbt build per day."""
    loaded, rejected = 0, []
    for day in daterange(start, end):
        try:
            validate_and_load(extract_and_land(day, source, settings), settings)
            loaded += 1
        except contracts.ContractViolation as exc:
            rejected.append(str(exc))
    build_models(settings)
    publish_serving(settings)
    return {"loaded_days": loaded, "rejected": rejected}


def replay_landing(settings: Settings) -> int:
    """Rebuild the bronze table from the landing zone alone, with no API calls."""
    count = 0
    for partition in landing.list_partitions(settings.landing_dir):
        validate_and_load(partition, settings)
        count += 1
    return count


def load_csv(path: Path, settings: Settings) -> dict:
    """Backfill from a CSV downloaded from the portal (one file can hold a whole month or year)."""
    from seoul_pipeline.sources.csv_files import extracts_from_csv

    loaded, rejected = 0, []
    for ex in extracts_from_csv(path):
        try:
            validate_and_load(landing.write_partition(settings.landing_dir, ex), settings)
            loaded += 1
        except contracts.ContractViolation as exc:
            rejected.append(str(exc))
    return {"loaded_days": loaded, "rejected": rejected}


def setup_logging() -> None:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
