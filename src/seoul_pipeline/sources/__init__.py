"""Sources return one day of ridership as a list of records with the OpenAPI field names.

Whatever the source (live API, downloaded CSV, synthetic generator), the records
look the same, so everything downstream has one input format.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

# Field names exactly as the Seoul OpenAPI service CardSubwayStatsNew returns them.
FIELDS = ("USE_YMD", "SBWY_ROUT_LN_NM", "SBWY_STNS_NM", "GTON_TNOPE", "GTOFF_TNOPE", "REG_YMDT")


@dataclass
class DayExtract:
    """One day of raw records plus what the source said about them."""

    use_date: date
    source: str
    records: list[dict]
    expected_rows: int | None = None  # list_total_count from the API, when the source reports it
    meta: dict = field(default_factory=dict)
