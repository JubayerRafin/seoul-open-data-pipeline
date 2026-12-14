# Seoul Open Data Pipeline

End-to-end data pipeline on Seoul open data: Airflow orchestration, dbt transformations,
data quality tests and an analytics dashboard.

Every day, Seoul publishes how many people tapped in and out at each of its ~600 subway
stations. This project loads that feed on a schedule, checks it with two quality gates,
models it with dbt into a small star schema, flags unusual days, and serves a Streamlit
dashboard. It runs on a laptop CPU with one `docker compose up`.

![CI](https://github.com/JubayerRafin/seoul-open-data-pipeline/actions/workflows/ci.yml/badge.svg)
![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12-blue)
![Airflow](https://img.shields.io/badge/Airflow-3.1-017CEE)
![dbt](https://img.shields.io/badge/dbt-1.12-FF694B)
![DuckDB](https://img.shields.io/badge/DuckDB-2.0-FFF000)

## Demo

> The demo assets below were made from the project's **synthetic** source (same schema and
> station names as the real feed, made-up counts), because the build machine could not reach
> data.seoul.go.kr. With a free API key the same commands load real ridership.

**A real run, recorded in the terminal:** a one-month backfill, the dbt build with every test,
a bad CSV file being stopped by the data contract, and the dashboard starting.

![Pipeline run](docs/images/pipeline_demo.gif)

**What the marts answer** (charts rendered straight from the serving database):

| City-wide daily boardings, with the 7-day average | Weekday, weekend and holiday profile |
|---|---|
| ![Daily trend](docs/images/daily_trend.png) | ![Day type profile](docs/images/weekday_profile.png) |
| **Boardings per line** | **Busiest stations on a weekday** |
| ![Line totals](docs/images/line_totals.png) | ![Top stations](docs/images/top_stations.png) |

The dashboard itself has five tabs: Overview, Lines, Stations, Unusual days and Data quality.

## Results at a glance

| | |
|---|---|
| Bad data caught | **12 of 12** injected fault types, 0 false alarms on a clean day |
| Daily run (extract → checks → dbt → publish) | **~5 s**, nearly flat from 30 days to 3 years of history |
| Backfill of 3 years (659k station-days) | **56 s** on a 4-core CPU, no GPU |
| Re-running a day | changes nothing (idempotent), verified by a table fingerprint |
| Peak memory | 245 MB pipeline, 506 MB dbt |
| Dashboard queries on 3 years | 2–17 ms |
| Tests | 60 pytest tests, 29 dbt data tests, 2 dbt unit tests, all passing |

Full numbers and method: [docs/EVALUATION.md](docs/EVALUATION.md).

## Architecture

```mermaid
flowchart LR
    API["Seoul Open API<br>(daily, 3-day lag)"] --> L
    CSV["Portal CSV files<br>(backfill)"] --> L
    L["Landing zone<br>raw JSONL + manifest<br>(immutable, sha256)"] --> C{"Gate 1<br>data contract"}
    C -- reject --> Q["Quarantine<br>+ audit log"]
    C -- pass --> B["Bronze<br>raw.card_subway_stats"]
    B --> S["dbt staging"] --> M["dbt marts<br>dims · incremental fact ·<br>summaries · anomalies"]
    M --> T{"Gate 2<br>dbt tests"}
    T -- pass --> V["serving.duckdb<br>(atomic copy)"] --> D["Streamlit<br>dashboard"]
    AF(["Airflow DAG: daily 07:00 KST,<br>retries, catch-up, freshness"]) -.-> L & C & M & V
```

* **Airflow 3** schedules one run per service day: `extract_and_land → validate_and_load → dbt_build → publish → check_freshness`.
  Extraction retries hourly while the day is not published; a contract failure stops at once.
* **The landing zone** keeps exactly what the source sent, so the warehouse can be rebuilt without the API.
* **Gate 1, the data contract** (Python, before loading): schema, types, ranges, uniqueness,
  row count against the API's own total. Bad days go to quarantine, never to the warehouse.
* **Bronze → staging → marts with dbt** on **DuckDB**. The fact table is incremental; loads are
  delete+insert per day, so every step is safe to re-run.
* **Gate 2, dbt tests**: keys, relationships, ranges, partial-publish and gap checks, source
  freshness, and unit tests for the trickiest SQL.
* **Publish** copies the warehouse to `serving.duckdb` with an atomic rename, so the dashboard
  never reads a half-built model and never blocks the loader (DuckDB allows one writer).

Design documents: [Research](docs/RESEARCH.md) · [HLD](docs/HLD.md) · [LLD](docs/LLD.md) ·
[Evaluation](docs/EVALUATION.md) · [Runbook](docs/RUNBOOK.md) · [Learning guide](docs/LEARNING_GUIDE.md)

## Data

[서울시 지하철 호선별 역별 승하차 인원 정보 (OA-12914)](https://data.seoul.go.kr/dataList/OA-12914/S/1/datasetView.do):
boardings and alightings per line and station per day, from 2015, updated daily about three
days late. Open API service `CardSubwayStatsNew`, plus monthly and yearly CSV files.
The portal places no restriction on use.

| Model | Grain | What it is for |
|---|---|---|
| `fct_station_daily` | station × day | boardings, alightings, total, net inflow, day type |
| `dim_station`, `dim_date` | station; day | line names in English, colours; weekends and Korean public holidays |
| `mart_daily_summary` | day | city totals, week-over-week change, 7-day average |
| `mart_line_daily` | line × day | which lines carry the city |
| `mart_station_profile` | station | commuter vs leisure stations (weekday vs weekend traffic) |
| `mart_station_anomalies` | station × day | days at 2× or ½ of that station's usual level |

## Quick start

### Option A: on your laptop, no API key (synthetic demo)

```bash
git clone https://github.com/JubayerRafin/seoul-open-data-pipeline.git
cd seoul-open-data-pipeline
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
make install
make demo          # 6 months of synthetic data: land, check, load, dbt build, publish
make dashboard     # http://localhost:8501
```

### Option B: real Seoul data

1. Get a free key: sign up at [data.seoul.go.kr](https://data.seoul.go.kr), then request an
   OpenAPI key (인증키 신청). It is issued at once.
2. `cp .env.example .env` and set `SEOUL_API_KEY`.
3. Check the key, then load data:

```bash
export $(grep -v '^#' .env | xargs)
seoul-pipeline smoke-api                                         # prints a few rows
seoul-pipeline backfill --start 2025-09-01 --end 2025-11-30      # one API call per page per day
make dashboard
```

For years of history, download the CSV files from the dataset page and run
`seoul-pipeline load-csv <files…>`, then `make build`.

### Option C: everything in Docker (Airflow + dashboard)

```bash
cp .env.example .env                              # set SEOUL_API_KEY, or PIPELINE_SOURCE=synthetic
docker compose --profile demo run --rm demo       # optional: synthetic data right away
docker compose up -d --build
```

* Airflow: http://localhost:8080 (local setup, no login). Turn on the `seoul_subway_daily` DAG.
* Dashboard: http://localhost:8501

Needs about 2 GB of free RAM.

## Command line

```text
seoul-pipeline smoke-api [--date D]                 fetch a few rows from the live API
seoul-pipeline run-day --date D [--source api|synthetic]
seoul-pipeline backfill --start D --end D [--source …]
seoul-pipeline load-csv FILE [FILE …]               portal CSV files (UTF-8 or CP949)
seoul-pipeline build [--full-refresh]               dbt build: models + all tests
seoul-pipeline freshness                            dbt source freshness
seoul-pipeline publish                              refresh the dashboard copy
seoul-pipeline replay                               rebuild bronze from the landing zone
```

A day that breaks the contract exits with code 2 and is moved to `data/quarantine/`.

## Project layout

```text
src/seoul_pipeline/   sources (API, CSV, synthetic), contract, landing, warehouse, publish, CLI
dbt/                  staging, marts, seeds (holidays, lines), generic + singular tests, unit tests
airflow/dags/         seoul_subway_daily.py
dashboard/            Streamlit app (all SQL in src/seoul_pipeline/queries.py)
evaluation/           fault injection, benchmark, Airflow run timing + results/*.json
tests/                pytest: units, dbt end to end, dashboard, DAG
docker/, docker-compose.yml, .github/workflows/ci.yml
docs/                 research, HLD, LLD, evaluation, runbook, learning guide
```

## Development

```bash
make lint     # ruff
make test     # unit, dbt and dashboard tests (no network, no Airflow needed)
```

CI runs lint and tests on Python 3.11 and 3.12, the DAG tests with Airflow 3.1.8, and builds
both Docker images. See [CONTRIBUTING](docs/CONTRIBUTING.md).

To capture real dashboard screenshots: run the dashboard, then
`pip install playwright && playwright install chromium && python scripts/capture_dashboard.py`.

## Limits

* Ridership is counted where a card is tapped; a transfer is not a second trip, so line totals
  are tap counts, not unique riders.
* The anomaly rule is a simple, explainable baseline (median of the same day type over 8 weeks);
  its precision on real data has not been measured yet.
* DuckDB fits this data (~220k rows a year). A multi-team warehouse would move the same dbt
  models to Postgres, BigQuery or Snowflake.

## License

[MIT](LICENSE)

## Author

**MD Jubayer Hossain** · [GitHub](https://github.com/JubayerRafin)

Data: Seoul Metropolitan Government, Seoul Open Data Plaza.
