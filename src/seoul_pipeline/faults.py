"""Fault injection: the kinds of bad data an upstream source really produces.

Used by the tests and by evaluation/fault_injection.py to measure which quality gate
catches which problem. Each function takes a clean DayExtract and returns a broken copy.
"""

from __future__ import annotations

import copy
from datetime import timedelta

from seoul_pipeline.sources import DayExtract


def _copy(ex: DayExtract) -> DayExtract:
    return copy.deepcopy(ex)


def duplicate_rows(ex: DayExtract, n: int = 5) -> DayExtract:
    out = _copy(ex)
    out.records += copy.deepcopy(out.records[:n])
    out.expected_rows = len(out.records)  # the source itself reports the duplicated count
    return out


def negative_counts(ex: DayExtract, n: int = 3) -> DayExtract:
    out = _copy(ex)
    for r in out.records[:n]:
        r["GTON_TNOPE"] = -abs(int(r["GTON_TNOPE"]) or 1)
    return out


def text_in_counts(ex: DayExtract, n: int = 3) -> DayExtract:
    out = _copy(ex)
    for r in out.records[:n]:
        r["GTOFF_TNOPE"] = "N/A"
    return out


def blank_station(ex: DayExtract, n: int = 2) -> DayExtract:
    out = _copy(ex)
    for r in out.records[:n]:
        r["SBWY_STNS_NM"] = " "
    return out


def renamed_column(ex: DayExtract) -> DayExtract:
    """Schema drift: the provider renames a field."""
    out = _copy(ex)
    for r in out.records:
        r["RIDE_PASGR_NUM"] = r.pop("GTON_TNOPE")
    return out


def wrong_date(ex: DayExtract, n: int = 10) -> DayExtract:
    out = _copy(ex)
    prev = (ex.use_date - timedelta(days=1)).strftime("%Y%m%d")
    for r in out.records[:n]:
        r["USE_YMD"] = prev
    return out


def truncated_download(ex: DayExtract, keep: float = 0.5) -> DayExtract:
    """The download stopped part way, but the source said how many rows to expect."""
    out = _copy(ex)
    out.records = out.records[: int(len(out.records) * keep)]
    return out


def partial_publish(ex: DayExtract, keep: float = 0.85) -> DayExtract:
    """Upstream published only part of the day, and reports that smaller count as the total."""
    out = _copy(ex)
    out.records = out.records[: int(len(out.records) * keep)]
    out.expected_rows = len(out.records)
    return out


def unit_error(ex: DayExtract, factor: int = 1000, n: int = 1) -> DayExtract:
    out = _copy(ex)
    for r in out.records[:n]:
        r["GTON_TNOPE"] = int(r["GTON_TNOPE"]) * factor
    return out


def unknown_line(ex: DayExtract) -> DayExtract:
    """A new line opens and appears in the data before anyone updates the reference table."""
    out = _copy(ex)
    out.records[0]["SBWY_ROUT_LN_NM"] = "신규노선"
    return out


def station_spike(ex: DayExtract, factor: float = 3.0) -> DayExtract:
    """A concert or festival: one station has three times its usual traffic (real, not an error)."""
    out = _copy(ex)
    for r in out.records:
        if r["SBWY_STNS_NM"] == "종합운동장":
            r["GTON_TNOPE"] = int(r["GTON_TNOPE"] * factor)
            r["GTOFF_TNOPE"] = int(r["GTOFF_TNOPE"] * factor)
    return out


def empty_day(ex: DayExtract) -> DayExtract:
    out = _copy(ex)
    out.records, out.expected_rows = [], 0
    return out


CONTRACT_FAULTS = {
    "duplicate_rows": duplicate_rows,
    "negative_counts": negative_counts,
    "text_in_counts": text_in_counts,
    "blank_station": blank_station,
    "renamed_column": renamed_column,
    "wrong_date": wrong_date,
    "truncated_download": truncated_download,
    "unit_error": unit_error,
    "empty_day": empty_day,
}
# These pass the raw contract on purpose; dbt tests or the anomaly mart should see them.
MODEL_FAULTS = {
    "partial_publish": partial_publish,
    "unknown_line": unknown_line,
    "station_spike": station_spike,
}
