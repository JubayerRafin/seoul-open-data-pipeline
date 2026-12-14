"""Times one real Airflow DAG run (`airflow dags test`) and the time of each task.

Run inside the Airflow environment, after a backfill so the warehouse exists:
    export AIRFLOW_HOME=/tmp/airflow DBT_BIN=$(which dbt) SEOUL_DATA_DIR=./data PIPELINE_CATCHUP=false
    airflow db migrate
    python evaluation/airflow_run.py 2025-12-04      # loads 2025-12-01 (3-day lag)
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

OUT = Path(__file__).parent / "results" / "airflow_run.json"
EVENT = re.compile(r"(\d{4}-\d\d-\d\dT[\d:.]+Z).*\[DAG TEST\] (starting|end)(?: task)? task_id=(\w+)")
ANSI = re.compile(r"\x1b\[[0-9;]*m")


def main(logical_date: str) -> None:
    started = time.perf_counter()
    proc = subprocess.run(
        ["airflow", "dags", "test", "seoul_subway_daily", logical_date, "-c", json.dumps({"source": "synthetic"})],
        capture_output=True,
        text=True,
    )
    wall = time.perf_counter() - started
    log = ANSI.sub("", proc.stdout + proc.stderr)
    times: dict[str, dict] = {}
    for line in log.splitlines():
        m = EVENT.match(line)
        if m:
            ts = datetime.fromisoformat(m.group(1).replace("Z", "+00:00"))
            times.setdefault(m.group(3), {})[m.group(2)] = ts
    tasks = {t: round((v["end"] - v["starting"]).total_seconds(), 2) for t, v in times.items() if len(v) == 2}
    states = re.findall(r"new_state=(\w+)", log)
    result = {
        "logical_date": logical_date,
        "exit_code": proc.returncode,
        "wall_seconds": round(wall, 1),
        "task_seconds": tasks,
        "task_states": {s: states.count(s) for s in sorted(set(states))},
        "loaded": re.findall(r"(\d{4}-\d{2}-\d{2}) synthetic: (\d+) rows, OK", log)[:1],
    }
    OUT.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "2025-12-04")
