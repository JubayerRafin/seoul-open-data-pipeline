"""Loading landed partitions into the DuckDB warehouse (the bronze layer) and keeping the audit trail.

Schemas in warehouse.duckdb:
    raw.card_subway_stats   one row per line/station/day, raw text exactly as landed + load metadata
    ops.load_audit          one row per load attempt: partition, rows, checks, status, timing
    ops.dbt_results         one row per dbt model/test of each build: status, rows, timing
    staging / marts / reference  (dbt) cleaned and modelled tables and seeds

Loading a day is delete-then-insert inside one transaction, keyed by the partition
date, so re-running a day replaces it instead of duplicating it.
"""

from __future__ import annotations

import json
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import duckdb

from seoul_pipeline.contracts import ValidationReport
from seoul_pipeline.landing import ROWS_FILE
from seoul_pipeline.sources import FIELDS

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS raw.card_subway_stats (
    use_ymd          VARCHAR,
    sbwy_rout_ln_nm  VARCHAR,
    sbwy_stns_nm     VARCHAR,
    gton_tnope       VARCHAR,
    gtoff_tnope      VARCHAR,
    reg_ymdt         VARCHAR,
    _partition_date  DATE NOT NULL,
    _source          VARCHAR NOT NULL,
    _load_id         VARCHAR NOT NULL,
    _loaded_at       TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS ops.load_audit (
    load_id         VARCHAR PRIMARY KEY,
    partition_date  DATE,
    source          VARCHAR,
    row_count       INTEGER,
    status          VARCHAR,          -- loaded | rejected
    checks          JSON,
    started_at      TIMESTAMP,
    finished_at     TIMESTAMP,
    duration_ms     DOUBLE
);
CREATE TABLE IF NOT EXISTS ops.dbt_results (
    invocation_id   VARCHAR,
    run_started_at  TIMESTAMP,
    unique_id       VARCHAR,
    resource_type   VARCHAR,
    status          VARCHAR,
    failures        INTEGER,
    rows_affected   INTEGER,
    execution_time  DOUBLE,
    message         VARCHAR
);
"""


def connect(path: Path, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    path = Path(path)
    if not read_only:
        path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path), read_only=read_only)
    if not read_only:
        con.execute(DDL)
    return con


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def record_audit(con, report: ValidationReport, status: str, started: float, load_id: str | None = None) -> str:
    load_id = load_id or uuid.uuid4().hex
    finished = time.perf_counter()
    con.execute(
        "INSERT INTO ops.load_audit VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            load_id,
            report.use_date,
            report.source,
            report.row_count,
            status,
            json.dumps([c.__dict__ for c in report.checks], ensure_ascii=False),
            _now(),
            _now(),
            (finished - started) * 1000,
        ],
    )
    return load_id


def load_partition(con, partition: Path, report: ValidationReport) -> str:
    """Replace one day in raw.card_subway_stats with the landed file. Returns the load id."""
    started = time.perf_counter()
    load_id = uuid.uuid4().hex
    rows_path = str(Path(partition) / ROWS_FILE)
    columns = ", ".join(f"'{f}': 'VARCHAR'" for f in FIELDS)
    select_cols = ", ".join(f'"{f}" AS {f.lower()}' for f in FIELDS)
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute("DELETE FROM raw.card_subway_stats WHERE _partition_date = ?", [report.use_date])
        con.execute(
            f"""
            INSERT INTO raw.card_subway_stats
            SELECT {select_cols}, ?::DATE, ?, ?, ?
            FROM read_json(?, format = 'newline_delimited', columns = {{{columns}}})
            """,
            [report.use_date, report.source, load_id, _now(), rows_path],
        )
        record_audit(con, report, "loaded", started, load_id)
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    return load_id


def save_dbt_results(con, run_results_path: Path) -> int:
    data = json.loads(Path(run_results_path).read_text(encoding="utf-8"))
    meta = data.get("metadata", {})
    rows = []
    for r in data.get("results", []):
        adapter = r.get("adapter_response") or {}
        rows.append(
            [
                meta.get("invocation_id"),
                meta.get("generated_at", "")[:19].replace("T", " ") or None,
                r.get("unique_id"),
                r.get("unique_id", "").split(".")[0],
                r.get("status"),
                r.get("failures"),
                adapter.get("rows_affected"),
                r.get("execution_time"),
                (r.get("message") or "")[:500],
            ]
        )
    if rows:
        con.executemany("INSERT INTO ops.dbt_results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    return len(rows)
