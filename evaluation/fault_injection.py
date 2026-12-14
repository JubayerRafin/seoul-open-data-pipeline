"""Fault-injection evaluation: does each kind of bad data get caught, and by which gate?

For every fault in seoul_pipeline.faults:
  1. start from a warehouse holding 61 clean days (synthetic),
  2. land the faulty day 62 and run it through the pipeline (contract, load, dbt build),
  3. record which gate noticed it: the raw contract, a failing dbt test, a dbt warning,
     the anomaly mart, or nothing.
Freshness is tested separately with data that ends 3 days ago (fresh) and 8 days ago (stale).

    python evaluation/fault_injection.py      # writes evaluation/results/fault_injection.json
"""

from __future__ import annotations

import json
import shutil
import tempfile
import time
from datetime import date, timedelta
from pathlib import Path

import duckdb

from seoul_pipeline import contracts, faults, landing, pipeline
from seoul_pipeline.config import load_settings
from seoul_pipeline.dbt_runner import DbtFailed
from seoul_pipeline.sources import synthetic

OUT = Path(__file__).parent / "results" / "fault_injection.json"
BASE_START, BASE_END = date(2025, 9, 1), date(2025, 10, 31)
FAULT_DAY = date(2025, 11, 1)  # a Saturday


def run_fault(template: Path, name: str, fault) -> dict:
    work = Path(tempfile.mkdtemp(prefix=f"fault-{name}-"))
    shutil.copytree(template, work / "data")
    s = load_settings(data_dir=work / "data")
    started = time.perf_counter()
    result = {"fault": name, "caught": False, "gate": "none", "check": "", "seconds": None}
    try:
        ex = fault(synthetic.generate_day(FAULT_DAY))
        pipeline.validate_and_load(landing.write_partition(s.landing_dir, ex), s)
        pipeline.build_models(s)
        with duckdb.connect(str(s.warehouse_path), read_only=True) as con:
            warns = con.execute("""
                select unique_id from ops.dbt_results
                where status = 'warn'
                  and invocation_id = (select invocation_id from ops.dbt_results order by run_started_at desc limit 1)
            """).fetchall()
            anomalies = con.execute(
                "select station_name, direction, ratio_to_baseline from marts.mart_station_anomalies "
                "where service_date = ?",
                [FAULT_DAY],
            ).fetchall()
        if warns:
            result.update(caught=True, gate="dbt test (warn)", check=", ".join(w[0].split(".")[2] for w in warns))
        elif anomalies:
            result.update(
                caught=True, gate="anomaly mart", check="; ".join(f"{a[0]} {a[1]} x{a[2]}" for a in anomalies)
            )
    except contracts.ContractViolation as exc:
        result.update(caught=True, gate="raw contract", check=", ".join(c.name for c in exc.report.errors))
    except DbtFailed:
        with duckdb.connect(str(s.warehouse_path), read_only=True) as con:
            failing = con.execute("""
                select unique_id from ops.dbt_results
                where status in ('fail', 'error')
                  and invocation_id = (select invocation_id from ops.dbt_results order by run_started_at desc limit 1)
            """).fetchall()
        result.update(caught=True, gate="dbt test (error)", check=", ".join(f[0].split(".")[2] for f in failing))
    result["seconds"] = round(time.perf_counter() - started, 2)
    shutil.rmtree(work)
    return result


def freshness_case(days_ago_end: int) -> dict:
    work = Path(tempfile.mkdtemp(prefix="fresh-"))
    s = load_settings(data_dir=work / "data")
    end = date.today() - timedelta(days=days_ago_end)
    pipeline.backfill(end - timedelta(days=20), end, "synthetic", s)
    try:
        pipeline.check_freshness(s)
        status = "pass"
    except DbtFailed as exc:
        status = "error" if "ERROR STALE" in str(exc) else f"failed: {str(exc)[:120]}"
    shutil.rmtree(work)
    return {"newest_day_age_days": days_ago_end, "freshness": status}


def main() -> None:
    template_root = Path(tempfile.mkdtemp(prefix="fault-template-"))
    base = load_settings(data_dir=template_root / "data")
    t0 = time.perf_counter()
    pipeline.backfill(BASE_START, BASE_END, "synthetic", base)
    baseline_seconds = round(time.perf_counter() - t0, 1)

    results = [run_fault(base.data_dir, n, f) for n, f in {**faults.CONTRACT_FAULTS, **faults.MODEL_FAULTS}.items()]
    clean = run_fault(base.data_dir, "control_clean_day", lambda ex: ex)
    fresh = [freshness_case(3), freshness_case(8)]
    shutil.rmtree(template_root)

    caught = sum(r["caught"] for r in results)
    report = {
        "baseline_days": (BASE_END - BASE_START).days + 1,
        "baseline_build_seconds": baseline_seconds,
        "faults": results,
        "faults_caught": caught,
        "faults_total": len(results),
        "control_clean_day_false_alarm": clean["caught"],
        "control": clean,
        "freshness": fresh,
    }
    OUT.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    for r in [*results, clean]:
        print(f"{r['fault']:<22} caught={r['caught']!s:<5} gate={r['gate']:<17} {r['check'][:70]}")
    print(f"\n{caught}/{len(results)} faults caught; clean control flagged: {clean['caught']}; freshness: {fresh}")


if __name__ == "__main__":
    main()
