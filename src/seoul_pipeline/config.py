"""Settings read from environment variables, with defaults that work on a laptop.

Everything the pipeline writes lives under one data directory:

    data/
      landing/subway_ridership/use_date=2025-11-01/rows.jsonl   raw, immutable, one file per day
      warehouse.duckdb                                           written by the loader and dbt
      serving.duckdb                                             read-only copy for the dashboard
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

# Seoul publishes each day's ridership about three days later (dataset page, OA-12914).
DEFAULT_LAG_DAYS = 3


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    api_key: str
    api_base_url: str
    page_size: int
    lag_days: int
    min_rows_per_day: int
    dbt_project_dir: Path
    dbt_bin: str

    @property
    def landing_dir(self) -> Path:
        return self.data_dir / "landing" / "subway_ridership"

    @property
    def warehouse_path(self) -> Path:
        return self.data_dir / "warehouse.duckdb"

    @property
    def serving_path(self) -> Path:
        return self.data_dir / "serving.duckdb"


def load_settings(**overrides) -> Settings:
    env = os.environ
    values = dict(
        data_dir=Path(env.get("SEOUL_DATA_DIR", REPO_ROOT / "data")).resolve(),
        api_key=env.get("SEOUL_API_KEY", "sample"),
        api_base_url=env.get("SEOUL_API_BASE_URL", "http://openapi.seoul.go.kr:8088"),
        # The Seoul OpenAPI returns at most 1,000 rows per request.
        page_size=int(env.get("SEOUL_API_PAGE_SIZE", "1000")),
        lag_days=int(env.get("SEOUL_LAG_DAYS", str(DEFAULT_LAG_DAYS))),
        # A full day has roughly 600 station rows; far fewer means a partial publish upstream.
        min_rows_per_day=int(env.get("SEOUL_MIN_ROWS_PER_DAY", "500")),
        dbt_project_dir=Path(env.get("DBT_PROJECT_DIR", REPO_ROOT / "dbt")).resolve(),
        dbt_bin=env.get("DBT_BIN", "dbt"),
    )
    values.update(overrides)
    return Settings(**values)
