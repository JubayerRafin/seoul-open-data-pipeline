"""Writes dbt/seeds/kr_public_holidays.csv from the `holidays` package (official Korean public holidays).

Run again when you need years beyond the current range:
    python scripts/generate_holiday_seed.py --start 2015 --end 2030
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

import holidays

OUT = Path(__file__).resolve().parents[1] / "dbt" / "seeds" / "kr_public_holidays.csv"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", type=int, default=2015)
    parser.add_argument("--end", type=int, default=2030)
    args = parser.parse_args()
    kr = holidays.country_holidays("KR", years=range(args.start, args.end + 1))
    with OUT.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["holiday_date", "holiday_name"])
        for day, name in sorted(kr.items()):
            writer.writerow([day.isoformat(), name])
    print(f"wrote {len(kr)} holidays to {OUT}")


if __name__ == "__main__":
    main()
