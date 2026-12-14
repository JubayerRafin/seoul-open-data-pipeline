"""Command line entry point: `seoul-pipeline <command>`.

seoul-pipeline smoke-api                          # check the API answers (works with the "sample" key)
seoul-pipeline run-day --date 2025-11-03 --source api
seoul-pipeline backfill --start 2025-01-01 --end 2025-11-30 --source api
seoul-pipeline load-csv CARD_SUBWAY_MONTH_202511.csv && seoul-pipeline build && seoul-pipeline publish
seoul-pipeline replay                             # rebuild bronze from landed files, no API calls
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, timedelta
from pathlib import Path

from seoul_pipeline import pipeline
from seoul_pipeline.config import load_settings
from seoul_pipeline.contracts import ContractViolation
from seoul_pipeline.sources import seoul_api


def _date(value: str) -> date:
    return date.fromisoformat(value)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="seoul-pipeline", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="command", required=True)

    smoke = sub.add_parser("smoke-api", help="fetch a few rows from the live API and print them")
    smoke.add_argument("--date", type=_date, default=date.today() - timedelta(days=4))

    day = sub.add_parser("run-day", help="extract, validate, load, build and publish one day")
    day.add_argument("--date", type=_date, required=True)
    day.add_argument("--source", choices=pipeline.SOURCES, default="api")

    back = sub.add_parser("backfill", help="load a date range, then build once")
    back.add_argument("--start", type=_date, required=True)
    back.add_argument("--end", type=_date, required=True)
    back.add_argument("--source", choices=pipeline.SOURCES, default="api")

    csv_ = sub.add_parser("load-csv", help="load CSV files downloaded from data.seoul.go.kr")
    csv_.add_argument("files", nargs="+", type=Path)

    build = sub.add_parser("build", help="dbt build: models plus all data tests")
    build.add_argument("--full-refresh", action="store_true")
    sub.add_parser("freshness", help="dbt source freshness")
    sub.add_parser("publish", help="copy the warehouse to the serving database")
    sub.add_parser("replay", help="reload bronze from the landing zone")

    args = parser.parse_args(argv)
    pipeline.setup_logging()
    settings = load_settings()

    try:
        if args.command == "smoke-api":
            ex = seoul_api.fetch_day(args.date, settings.api_key, settings.api_base_url)
            print(f"{len(ex.records)} rows returned (source reports {ex.expected_rows} for {args.date})")
            for row in ex.records[:5]:
                print(json.dumps(row, ensure_ascii=False))
        elif args.command == "run-day":
            print(pipeline.run_day(args.date, args.source, settings).summary())
        elif args.command == "backfill":
            print(
                json.dumps(pipeline.backfill(args.start, args.end, args.source, settings), ensure_ascii=False, indent=2)
            )
        elif args.command == "load-csv":
            for f in args.files:
                print(f, json.dumps(pipeline.load_csv(f, settings), ensure_ascii=False))
        elif args.command == "build":
            pipeline.build_models(settings, full_refresh=args.full_refresh)
        elif args.command == "freshness":
            pipeline.check_freshness(settings)
        elif args.command == "publish":
            print(pipeline.publish_serving(settings))
        elif args.command == "replay":
            print(f"reloaded {pipeline.replay_landing(settings)} partitions")
    except ContractViolation as exc:
        print(f"contract violation: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
