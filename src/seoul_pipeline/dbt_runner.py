"""Runs dbt as a separate process, the same way Airflow does.

dbt is called through its command line rather than imported, so it can live in its
own virtual environment (dbt and Airflow pin conflicting libraries). The warehouse
path reaches dbt through an environment variable read in dbt/profiles.yml.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

from seoul_pipeline.config import Settings


class DbtFailed(RuntimeError):
    pass


def run_dbt(settings: Settings, *args: str, check: bool = True) -> subprocess.CompletedProcess:
    env = {
        **os.environ,
        "SEOUL_WAREHOUSE_PATH": str(settings.warehouse_path),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    cmd = [
        settings.dbt_bin,
        *args,
        "--project-dir",
        str(settings.dbt_project_dir),
        "--profiles-dir",
        str(settings.dbt_project_dir),
    ]
    result = subprocess.run(cmd, env=env, capture_output=True, text=True)
    if check and result.returncode != 0:
        tail = "\n".join((result.stdout + result.stderr).splitlines()[-40:])
        raise DbtFailed(f"{' '.join(args)} failed (exit {result.returncode}):\n{tail}")
    return result


def run_results_path(settings: Settings) -> Path:
    # DBT_TARGET_PATH moves dbt's output folder (used when the project folder is read-only)
    target = os.environ.get("DBT_TARGET_PATH")
    return (Path(target) if target else settings.dbt_project_dir / "target") / "run_results.json"
