"""Publishing: give the dashboard a consistent, read-only copy of the warehouse.

DuckDB allows one writer per file. If the dashboard read warehouse.duckdb directly,
it would block (or be blocked by) the nightly load, and it could see a half-built
set of tables. So after a successful build the warehouse is checkpointed and copied
to serving.duckdb under a temporary name, then swapped in with an atomic rename.
Readers always see either yesterday's complete copy or today's complete copy.
"""

from __future__ import annotations

import os
import shutil
import uuid
from pathlib import Path

import duckdb


def publish(warehouse_path: Path, serving_path: Path) -> Path:
    warehouse_path, serving_path = Path(warehouse_path), Path(serving_path)
    with duckdb.connect(str(warehouse_path)) as con:
        con.execute("CHECKPOINT")  # flush the write-ahead log into the main file
    tmp = serving_path.with_name(f".{serving_path.name}.{uuid.uuid4().hex[:8]}.tmp")
    shutil.copy2(warehouse_path, tmp)
    os.replace(tmp, serving_path)
    return serving_path
