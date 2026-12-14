# Evaluation

A pipeline is only as good as what it does on a bad day. This document measures two things:
**does it catch bad data**, and **is it fast and light enough to run every day on a laptop CPU**.
Every number below comes from a script in `evaluation/` and is saved in `evaluation/results/`,
so you can re-run it and compare.

> **About the data.** The machine these numbers were measured on could not reach
> data.seoul.go.kr, so every run used the built-in synthetic source: the same six fields,
> the same ~600 stations a day and realistic weekday, weekend and holiday patterns, with
> made-up counts. Speed and data-quality results depend on row counts and shapes, not on
> the exact values, so they carry over to real data. Real API results are listed under
> "Not tested here" at the end.

## 1. Test machine

| | |
|---|---|
| CPU | 4 vCPU (x86-64), no GPU |
| OS / Python | Linux, Python 3.12.3 |
| Versions | DuckDB 2.0.1, dbt-core 1.12.8, dbt-duckdb 1.11.1, Airflow 3.1.8, Streamlit 1.68.0 |

## 2. Correctness: the test suite

| Suite | Count | Result |
|---|---|---|
| pytest: sources, contract, landing, warehouse | 47 | pass |
| pytest: dbt models end to end, dashboard (Streamlit AppTest) | 9 | pass |
| pytest: Airflow DAG structure (separate Airflow env, `-m airflow`) | 4 | pass |
| dbt data tests (on 122 days) | 29 | pass |
| dbt unit tests | 2 | pass |

## 3. Data quality: fault injection

`evaluation/fault_injection.py` builds a clean 61-day baseline, then for each fault it
breaks one new day in a realistic way, runs the normal pipeline, and records which gate
stopped it. A clean day is run as a control to check for false alarms.

| # | Fault (what goes wrong upstream) | Caught | Gate | Check | Time to detect |
|---|---|---|---|---|---|
| 1 | The same station appears twice | ✅ | raw contract | `line_station_unique` | 0.05 s |
| 2 | Negative counts | ✅ | raw contract | `counts_are_non_negative_integers` | 0.05 s |
| 3 | Text in a count field | ✅ | raw contract | `counts_are_non_negative_integers` | 0.06 s |
| 4 | Blank station name | ✅ | raw contract | `line_and_station_not_blank` | 0.06 s |
| 5 | A column renamed by the provider | ✅ | raw contract | `schema_has_all_fields` | 0.06 s |
| 6 | Rows for the wrong date | ✅ | raw contract | `use_date_matches_partition` | 0.06 s |
| 7 | Download cut off half way | ✅ | raw contract | `min_row_count`, `row_count_matches_source` | 0.06 s |
| 8 | Counts in the wrong unit (×1000) | ✅ | raw contract | `counts_below_sanity_ceiling` | 0.06 s |
| 9 | Empty day | ✅ | raw contract | `min_row_count` | 0.05 s |
| 10 | Partial publish: 85 % of stations, every row valid | ✅ | dbt test (error) | `assert_station_count_not_dropping` | 5.9 s |
| 11 | A new line name nobody told us about | ✅ | dbt test (warn) | `relationships` dim_station → subway_lines | 6.5 s |
| 12 | One station 3× busier than normal (a concert) | ✅ | anomaly mart | 종합운동장 listed at 2.93× its baseline | 6.2 s |
| — | **Control: clean day** | no alarm | — | — | 6.8 s |

**Result: 12 of 12 faults caught, 0 false alarms.**

Why two gates: faults 1–9 are visible in the raw file alone and are stopped in
milliseconds before they touch the warehouse. Fault 10 is not visible row by row (every row
is valid); only a comparison with previous days finds it, which is what the dbt layer is for.
Faults 11 and 12 are not *errors*: a new line or a busy day can be real, so they are reported
(warning, anomaly list) without stopping the pipeline.

**Freshness:** with the newest day 3 days old, `dbt source freshness` passes; with it 8 days old
it fails with an error (warn after 4, error after 7 days).

## 4. Speed and resources

`evaluation/benchmark.py` backfills three history sizes from scratch (about 600 station rows
per day), then measures a normal daily run, a run with no new data, and a re-run of the same day.

| | 30 days | 1 year | 3 years |
|---|---|---|---|
| Fact rows | 19,800 | 220,800 | 658,800 |
| Backfill: land | 0.15 s | 2.02 s | 6.33 s |
| Backfill: contract + load | 1.07 s | 13.28 s | 41.99 s |
| Backfill: full dbt build (all models and tests) | 6.51 s | 7.33 s | 7.25 s |
| Backfill: publish | 0.03 s | 0.02 s | 0.03 s |
| **Backfill total** | **7.75 s** | **22.65 s** | **55.6 s** |
| Land + load throughput | 14,810 rows/s | 14,318 rows/s | 13,599 rows/s |
| **Daily incremental run** (extract → publish, median of 3) | **4.61 s** | **4.77 s** | **5.11 s** |
| dbt build with no new data | 4.10 s | 4.29 s | 5.49 s |
| Re-run the same day | 4.47 s | 4.15 s | 6.31 s |
| Fact table unchanged after re-run (idempotent) | yes | yes | yes |
| Disk: landing / warehouse / serving | 3 / 6.3 / 6.8 MB | 34 / 13.1 / 12.3 MB | 101 / 27.3 / 27.3 MB |

Peak memory: **245 MB** for the pipeline process, **506 MB** for the largest dbt subprocess.

What the numbers say:
* **The daily run costs about 5 seconds and barely grows with history** (4.6 s at 30 days,
  5.1 s at 3 years), because the fact table is incremental. Most of those seconds are dbt
  starting up and parsing the project, which is a fixed cost.
* **The full dbt build hardly grows either** (6.5 → 7.3 s from 20k to 660k rows): DuckDB's
  columnar engine handles this size easily on one laptop.
* **The bulk load is the slow part of a backfill** (42 s of 56 s for 3 years), because every day
  is checked by the Python contract. That is a deliberate trade: correctness first, and it still
  loads 3 years in under a minute.
* **DuckDB compresses well:** 101 MB of raw JSON lines become a 27 MB warehouse.

### Dashboard queries (3 years of data, median of 20 runs)

| Query | ms |
|---|---|
| KPIs | 16.5 |
| Daily trend | 3.6 |
| Line totals | 5.1 |
| Top stations | 4.7 |
| One station's history | 2.2 |
| Weekday / weekend / holiday profile | 6.0 |
| Unusual days | 3.7 |
| Load audit | 5.0 |

Every query answers in under 20 ms, so the dashboard needs no cache or pre-aggregation server.

## 5. Orchestration: a real Airflow run

`evaluation/airflow_run.py` runs the actual DAG with `airflow dags test` (Airflow 3.1.8, in its
own virtual env, dbt in another) for logical date 2025-12-06, which loads service day 2025-12-03.

| Task | Seconds | State |
|---|---|---|
| extract_and_land | 1.77 | success |
| validate_and_load | 1.67 | success (600 rows) |
| dbt_build | 6.23 | success |
| publish | 1.66 | success |
| check_freshness | 1.33 | skipped (an old logical date counts as a backfill run) |
| **Whole run** | **16.2** | exit 0 |

Task times include Airflow's own start-up per task, which is why they are larger than the
same steps run from the CLI.

## 6. How to reproduce

```bash
make install                                  # venv with pipeline, dbt, dashboard, dev tools
python evaluation/fault_injection.py          # → evaluation/results/fault_injection.json
python evaluation/benchmark.py                # → evaluation/results/benchmark.json (a few minutes)
# Airflow run: in a separate venv with Airflow installed (see CONTRIBUTING.md), after a backfill
export AIRFLOW_HOME=/tmp/airflow DBT_BIN=$(which dbt) SEOUL_DATA_DIR=./data PIPELINE_CATCHUP=false
airflow db migrate
python evaluation/airflow_run.py 2025-12-06    # loads 2025-12-03
```

## 7. Not tested here, and why

| Item | Why not | How to test it |
|---|---|---|
| The live Seoul Open API | The test machine could not reach `openapi.seoul.go.kr` | Get a free key (README), then `seoul-pipeline smoke-api` and `seoul-pipeline run-day --date <4 days ago>` |
| Real CSV files from the portal | Same: the download site was not reachable | Download one month's `CARD_SUBWAY_MONTH_YYYYMM.csv`, run `seoul-pipeline load-csv <file>` |
| `docker compose up` | No Docker daemon on the test machine | The CI `docker` job builds both images; run `make up` locally |
| Airflow UI and scheduler in Docker | Same | `make up`, open http://localhost:8080 |
| Dashboard screenshots | No browser available on the test machine (the app itself was tested with Streamlit's AppTest) | `python scripts/capture_dashboard.py` after `make demo` |

Limits of the method: the synthetic data has no real disruptions, so the anomaly detector's
precision on real Seoul data (how many listed days are actually interesting) is unknown until
it runs on a few months of real data.
