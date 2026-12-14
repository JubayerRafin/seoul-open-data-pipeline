"""Reader for the monthly/yearly CSV downloads of the same dataset (OA-12914).

The portal offers files such as CARD_SUBWAY_MONTH_202511.csv. They are the fastest
way to backfill years of history (one download instead of thousands of API calls).
Headers are Korean and older files are encoded in CP949, so both are handled here
and the rows are renamed to the OpenAPI field names.
"""

from __future__ import annotations

import csv
import io
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path

from seoul_pipeline.sources import DayExtract

# Korean CSV header -> OpenAPI field name
HEADER_MAP = {
    "사용일자": "USE_YMD",
    "노선명": "SBWY_ROUT_LN_NM",
    "역명": "SBWY_STNS_NM",
    "승차총승객수": "GTON_TNOPE",
    "하차총승객수": "GTOFF_TNOPE",
    "등록일자": "REG_YMDT",
}
ENCODINGS = ("utf-8-sig", "cp949")


def _decode(raw: bytes) -> str:
    for encoding in ENCODINGS:
        try:
            return raw.decode(encoding)
        except UnicodeDecodeError:
            continue
    raise ValueError("file is neither UTF-8 nor CP949")


def read_csv_file(path: Path) -> dict[date, list[dict]]:
    """Return the rows of one file grouped by use date, with OpenAPI field names."""
    text = _decode(Path(path).read_bytes())
    reader = csv.DictReader(io.StringIO(text))
    unknown = [
        h for h in (reader.fieldnames or []) if h.strip() not in HEADER_MAP and h.strip() not in HEADER_MAP.values()
    ]
    if unknown:
        raise ValueError(f"{path}: unexpected columns {unknown}; the file layout may have changed")
    by_day: dict[date, list[dict]] = defaultdict(list)
    for row in reader:
        record = {
            HEADER_MAP.get(k.strip(), k.strip()): (v.strip() if isinstance(v, str) else v) for k, v in row.items()
        }
        use_ymd = record.get("USE_YMD", "")
        by_day[datetime.strptime(use_ymd, "%Y%m%d").date()].append(record)
    return dict(by_day)


def extracts_from_csv(path: Path) -> list[DayExtract]:
    return [
        DayExtract(use_date=d, source="seoul_csv", records=rows, meta={"file": Path(path).name})
        for d, rows in sorted(read_csv_file(path).items())
    ]
