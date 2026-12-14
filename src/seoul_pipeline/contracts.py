"""The raw data contract: checks every day's records before they enter the warehouse.

This is the first of two quality gates. It runs on the raw records, in Python,
before anything is written to DuckDB, so a broken upstream file never reaches the
models. The second gate is the dbt tests, which check the modelled tables.

Each check returns how many rows break it. A failing check with severity "error"
stops the run; "warn" is recorded and shown on the dashboard but lets the run go on.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import date

from seoul_pipeline.sources import FIELDS, DayExtract

# A busy hub moves about 100k people a day; ten times that is a unit or parsing error.
MAX_DAILY_COUNT = 1_000_000


@dataclass
class CheckResult:
    name: str
    severity: str  # "error" or "warn"
    failed_rows: int
    detail: str = ""

    @property
    def passed(self) -> bool:
        return self.failed_rows == 0


@dataclass
class ValidationReport:
    use_date: date
    source: str
    row_count: int
    checks: list[CheckResult] = field(default_factory=list)

    @property
    def errors(self) -> list[CheckResult]:
        return [c for c in self.checks if c.severity == "error" and not c.passed]

    @property
    def warnings(self) -> list[CheckResult]:
        return [c for c in self.checks if c.severity == "warn" and not c.passed]

    @property
    def ok(self) -> bool:
        return not self.errors

    def to_dict(self) -> dict:
        d = asdict(self)
        d["use_date"] = self.use_date.isoformat()
        d["ok"] = self.ok
        return d

    def summary(self) -> str:
        bad = ", ".join(f"{c.name} ({c.failed_rows} rows{': ' + c.detail if c.detail else ''})" for c in self.errors)
        return f"{self.use_date} {self.source}: {self.row_count} rows, " + ("OK" if self.ok else f"FAILED: {bad}")


class ContractViolation(ValueError):
    def __init__(self, report: ValidationReport):
        super().__init__(report.summary())
        self.report = report


def _as_count(value) -> int | None:
    """Counts arrive as int, float or string depending on the source; None when not a whole number."""
    if value is None or value == "":
        return None
    try:
        number = float(str(value).replace(",", ""))
    except ValueError:
        return None
    return int(number) if number.is_integer() else None


def validate(extract: DayExtract, min_rows: int = 500) -> ValidationReport:
    rows = extract.records
    report = ValidationReport(use_date=extract.use_date, source=extract.source, row_count=len(rows))
    add = report.checks.append

    missing_fields = sorted({f for r in rows for f in FIELDS if f not in r})
    add(CheckResult("schema_has_all_fields", "error", len(missing_fields), ", ".join(missing_fields)))

    add(
        CheckResult(
            "min_row_count",
            "error",
            0 if len(rows) >= min_rows else 1,
            f"{len(rows)} < {min_rows}" if len(rows) < min_rows else "",
        )
    )

    if extract.expected_rows is not None:
        diff = abs(extract.expected_rows - len(rows))
        add(
            CheckResult(
                "row_count_matches_source", "error", diff, f"source said {extract.expected_rows}" if diff else ""
            )
        )

    wanted = extract.use_date.strftime("%Y%m%d")
    add(CheckResult("use_date_matches_partition", "error", sum(1 for r in rows if str(r.get("USE_YMD")) != wanted)))

    add(
        CheckResult(
            "line_and_station_not_blank",
            "error",
            sum(
                1
                for r in rows
                if not str(r.get("SBWY_ROUT_LN_NM") or "").strip() or not str(r.get("SBWY_STNS_NM") or "").strip()
            ),
        )
    )

    bad_counts = 0
    out_of_range = 0
    for r in rows:
        for key in ("GTON_TNOPE", "GTOFF_TNOPE"):
            n = _as_count(r.get(key))
            if n is None or n < 0:
                bad_counts += 1
            elif n > MAX_DAILY_COUNT:
                out_of_range += 1
    add(CheckResult("counts_are_non_negative_integers", "error", bad_counts))
    add(
        CheckResult(
            "counts_below_sanity_ceiling", "error", out_of_range, f"> {MAX_DAILY_COUNT:,}" if out_of_range else ""
        )
    )

    keys = [(str(r.get("SBWY_ROUT_LN_NM")).strip(), str(r.get("SBWY_STNS_NM")).strip()) for r in rows]
    add(CheckResult("line_station_unique", "error", len(keys) - len(set(keys))))

    zero_rows = sum(1 for r in rows if _as_count(r.get("GTON_TNOPE")) == 0 and _as_count(r.get("GTOFF_TNOPE")) == 0)
    add(
        CheckResult(
            "few_stations_with_zero_traffic",
            "warn",
            zero_rows if zero_rows > max(5, len(rows) * 0.02) else 0,
            f"{zero_rows} stations report 0 in and 0 out" if zero_rows else "",
        )
    )
    return report
