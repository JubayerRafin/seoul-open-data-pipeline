"""Speed and resource benchmark on CPU, at three history sizes.

For 30 days, 1 year and 3 years of synthetic data (600 stations a day, the size of
the real feed) it measures:
  * backfill time per stage: extract+land, contract+load, dbt build, publish
  * the daily incremental run (one new day: land, load, dbt build, publish), median of 3
  * re-running the same day (idempotency): row counts and a checksum must not change
  * dashboard query latency per panel, median of 20 runs
  * peak memory (this process and the dbt subprocesses) and disk use

    python evaluation/benchmark.py            # writes evaluation/results/benchmark.json
"""

from __future__ import annotations

import json
import os
import platform
import resource
import shutil
import statistics
import tempfile
import time
from datetime import date, timedelta
from pathlib import Path

import duckdb

from seoul_pipeline import pipeline, queries
from seoul_pipeline.config import load_settings
from seoul_pipeline.dbt_runner import run_dbt

OUT = Path(__file__).parent / "results" / "benchmark.json"
END = date(2025, 11, 30)
SIZES = {"30_days": 30, "1_year": 365, "3_years": 1095}


def du_mb(path: Path) -> float:
    if path.is_file():
        return round(path.stat().st_size / 1e6, 1)
    return round(sum(p.stat().st_size for p in path.rglob("*") if p.is_file()) / 1e6, 1)


def fct_fingerprint(path: Path) -> tuple:
    with duckdb.connect(str(path), read_only=True) as con:
        return con.execute(
            "select count(*), sum(boardings), sum(alightings), "
            "sum(hash(service_date, station_key, boardings)) from marts.fct_station_daily"
        ).fetchone()


def timed(fn, *args):
    t = time.perf_counter()
    out = fn(*args)
    return out, time.perf_counter() - t


def bench_size(days: int) -> dict:
    work = Path(tempfile.mkdtemp(prefix=f"bench-{days}-"))
    s = load_settings(data_dir=work / "data")
    start = END - timedelta(days=days - 1)

    t_land = t_load = 0.0
    for day in pipeline.daterange(start, END):
        part, dt = timed(pipeline.extract_and_land, day, "synthetic", s)
        t_land += dt
        _, dt = timed(pipeline.validate_and_load, part, s)
        t_load += dt
    _, t_build = timed(pipeline.build_models, s)
    _, t_publish = timed(pipeline.publish_serving, s)

    # daily incremental runs: three new days after END
    daily = []
    for i in range(1, 4):
        _, dt = timed(pipeline.run_day, END + timedelta(days=i), "synthetic", s)
        daily.append(dt)

    # idempotency: run the last day again and compare the fact table
    before = fct_fingerprint(s.warehouse_path)
    _, t_rerun = timed(pipeline.run_day, END + timedelta(days=3), "synthetic", s)
    after = fct_fingerprint(s.warehouse_path)

    # dbt build when nothing changed (incremental model has no new rows)
    _, t_noop = timed(run_dbt, s, "build")

    # dashboard queries on the published copy
    latency = {}
    with duckdb.connect(str(s.serving_path), read_only=True) as con:
        last = queries.latest_date(con)
        first = last - timedelta(days=90)
        label = queries.station_list(con)[0]
        panels = {
            "kpis": lambda: queries.kpis(con, last),
            "daily_trend": lambda: queries.daily_trend(con, first, last),
            "line_totals": lambda: queries.line_totals(con, first, last),
            "top_stations": lambda: queries.top_stations(con),
            "station_history": lambda: queries.station_history(con, label, first, last),
            "day_type_profile": lambda: queries.day_type_profile(con),
            "anomalies": lambda: queries.anomalies(con, first),
            "load_audit": lambda: queries.load_audit(con),
        }
        for name, fn in panels.items():
            runs = []
            for _ in range(20):
                _, dt = timed(fn)
                runs.append(dt * 1000)
            latency[name] = round(statistics.median(runs), 2)
        rows = con.execute("select count(*) from marts.fct_station_daily").fetchone()[0]

    result = {
        "days": days + 3,
        "fact_rows": rows,
        "backfill_seconds": {
            "extract_and_land": round(t_land, 2),
            "contract_and_load": round(t_load, 2),
            "dbt_build_full": round(t_build, 2),
            "publish": round(t_publish, 2),
            "total": round(t_land + t_load + t_build + t_publish, 2),
        },
        "rows_per_second_land_and_load": round(days * 600 / (t_land + t_load)),
        "daily_incremental_run_seconds_median": round(statistics.median(daily), 2),
        "dbt_build_no_new_data_seconds": round(t_noop, 2),
        "rerun_same_day": {"seconds": round(t_rerun, 2), "fact_table_unchanged": before == after},
        "dashboard_query_ms_median": latency,
        "disk_mb": {
            "landing": du_mb(s.landing_dir),
            "warehouse": du_mb(s.warehouse_path),
            "serving": du_mb(s.serving_path),
        },
    }
    shutil.rmtree(work)
    return result


def main() -> None:
    results = {}
    for name, days in SIZES.items():
        print(f"benchmarking {name} ...", flush=True)
        results[name] = bench_size(days)
        print(json.dumps(results[name], indent=2), flush=True)
    report = {
        "machine": {
            "cpu_count": os.cpu_count(),
            "platform": platform.platform(),
            "python": platform.python_version(),
            "duckdb": duckdb.__version__,
            "gpu": "none",
        },
        "peak_rss_mb": {
            "pipeline_process": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1),
            "largest_dbt_subprocess": round(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024, 1),
        },
        "sizes": results,
    }
    OUT.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report["peak_rss_mb"]))


if __name__ == "__main__":
    main()
