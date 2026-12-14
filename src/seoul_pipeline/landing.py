"""The landing zone: raw records exactly as received, one folder per day.

    landing/subway_ridership/use_date=2025-11-01/rows.jsonl
    landing/subway_ridership/use_date=2025-11-01/_manifest.json

Why keep raw files at all, when they go into DuckDB a moment later?
* Replay: if a model or the loader has a bug, the warehouse can be rebuilt from
  these files without calling the API again.
* Audit: the manifest records where the data came from, when, how many rows and a
  checksum, so you can prove what was loaded.

Writes are atomic: the folder is written under a temporary name and renamed into
place, so a crash never leaves half a partition. Writing a day twice replaces it
(idempotent), it never appends.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import uuid
from datetime import UTC, date, datetime
from pathlib import Path

from seoul_pipeline.sources import DayExtract

ROWS_FILE = "rows.jsonl"
MANIFEST_FILE = "_manifest.json"


def partition_dir(landing_dir: Path, use_date: date) -> Path:
    return Path(landing_dir) / f"use_date={use_date.isoformat()}"


def write_partition(landing_dir: Path, extract: DayExtract) -> Path:
    final = partition_dir(landing_dir, extract.use_date)
    final.parent.mkdir(parents=True, exist_ok=True)
    tmp = final.parent / f".tmp-{final.name}-{uuid.uuid4().hex[:8]}"
    tmp.mkdir()
    body = "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in extract.records).encode("utf-8")
    (tmp / ROWS_FILE).write_bytes(body)
    manifest = {
        "use_date": extract.use_date.isoformat(),
        "source": extract.source,
        "row_count": len(extract.records),
        "expected_rows": extract.expected_rows,
        "sha256": hashlib.sha256(body).hexdigest(),
        "landed_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "meta": extract.meta,
    }
    (tmp / MANIFEST_FILE).write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    if final.exists():
        old = final.parent / f".old-{final.name}-{uuid.uuid4().hex[:8]}"
        os.replace(final, old)
        os.replace(tmp, final)
        shutil.rmtree(old)
    else:
        os.replace(tmp, final)
    return final


def read_partition(path: Path) -> tuple[DayExtract, dict]:
    path = Path(path)
    manifest = json.loads((path / MANIFEST_FILE).read_text(encoding="utf-8"))
    body = (path / ROWS_FILE).read_bytes()
    if hashlib.sha256(body).hexdigest() != manifest["sha256"]:
        raise ValueError(f"{path}: checksum mismatch, the raw file changed after landing")
    records = [json.loads(line) for line in body.decode("utf-8").splitlines() if line.strip()]
    extract = DayExtract(
        use_date=date.fromisoformat(manifest["use_date"]),
        source=manifest["source"],
        records=records,
        expected_rows=manifest.get("expected_rows"),
        meta=manifest.get("meta", {}),
    )
    return extract, manifest


def list_partitions(landing_dir: Path) -> list[Path]:
    return sorted(p for p in Path(landing_dir).glob("use_date=*") if (p / MANIFEST_FILE).exists())
