# Low-Level Design (LLD)

This document describes each component in the order data flows through it: the
module, its inputs and outputs, and the rules it follows. Read [HLD.md](HLD.md) first.

## 1. Repository layout

```
src/seoul_pipeline/
  config.py            Settings (env vars → paths, key, lag, thresholds)
  sources/
    __init__.py        FIELDS (the 6 source fields) and DayExtract
    seoul_api.py       Open API client: paging, retries, API error codes
    csv_files.py       Portal CSV reader: Korean headers, UTF-8 / CP949
    synthetic.py       Deterministic offline data with the same schema
  contracts.py         Gate 1: raw data contract
  landing.py           Landing zone: atomic, checksummed partitions
  warehouse.py         Bronze table, audit tables, partition load
  dbt_runner.py        Runs dbt as a subprocess
  pipeline.py          The steps as plain functions (used by Airflow and the CLI)
  publish.py           Atomic copy to the serving database
  queries.py           Every SQL query the dashboard runs
  faults.py            Fault injection used by the evaluation
  cli.py               `seoul-pipeline` command
dbt/                   dbt project "seoul": seeds, staging, marts, tests, macros
airflow/dags/          seoul_subway_daily.py (the DAG only describes order and retries)
dashboard/app.py       Streamlit app
evaluation/            fault_injection.py, benchmark.py, airflow_run.py, results/*.json
scripts/               holiday seed, demo charts, terminal GIF, dashboard screenshots
docker/, docker-compose.yml, .github/workflows/ci.yml
```

Design rule: **all logic lives in the package.** The DAG, the CLI and the tests call
the same functions in `pipeline.py`, so everything can be tested without Airflow.

## 2. Configuration (`config.py`)

| Setting | Env var | Default | Used for |
|---|---|---|---|
| `data_dir` | `SEOUL_DATA_DIR` | `./data` | landing, quarantine, warehouse, serving |
| `api_key` | `SEOUL_API_KEY` | `sample` | Open API key (free from data.seoul.go.kr) |
| `api_base_url` | `SEOUL_API_BASE_URL` | `http://openapi.seoul.go.kr:8088` | tests point it elsewhere |
| `page_size` | `SEOUL_API_PAGE_SIZE` | 1000 | API maximum per request |
| `lag_days` | `SEOUL_LAG_DAYS` | 3 | a run on day D loads D−3 |
| `min_rows_per_day` | `SEOUL_MIN_ROWS_PER_DAY` | 500 | contract row-count floor (~600 stations exist) |
| `dbt_project_dir` | `DBT_PROJECT_DIR` | `./dbt` | |
| `dbt_bin` | `DBT_BIN` | `dbt` | path to dbt in its own venv |

Derived paths: `landing_dir = data_dir/landing/subway_ridership`,
`warehouse_path = data_dir/warehouse.duckdb`, `serving_path = data_dir/serving.duckdb`.

## 3. Sources

All sources return a `DayExtract(use_date, source, records, expected_rows, meta)`.
`records` are dicts with the API's own field names, so everything after extract is
source-agnostic.

| Field | Meaning | Example |
|---|---|---|
| `USE_YMD` | service date | `20251103` |
| `SBWY_ROUT_LN_NM` | line name | `2호선` |
| `SBWY_STNS_NM` | station name | `강남` |
| `GTON_TNOPE` | people who tapped in (boardings) | `98213` |
| `GTOFF_TNOPE` | people who tapped out (alightings) | `101544` |
| `REG_YMDT` | when Seoul registered the row | `20251106` |

### 3.1 Open API client (`seoul_api.fetch_day`)

1. Request rows `1–1000`, read `list_total_count`, keep requesting `1001–2000`, … until all rows are fetched.
2. HTTP 429/5xx, timeouts and connection errors are retried 3 times with exponential back-off (2 s, 4 s, 8 s). Other HTTP errors fail at once.
3. `RESULT.CODE`: `INFO-000` → data; `INFO-200` → `NoDataYet` (the day is not published yet; Airflow retries the task hourly); anything else (e.g. invalid key) → `SeoulApiError`.
4. `expected_rows` is the API's own `list_total_count`, which the contract later compares with what was received (catches truncated pages).
5. With the shared key `sample` the API serves rows 1–5 only, so the client makes one request; that is only for `seoul-pipeline smoke-api`.

### 3.2 CSV reader (`csv_files.extracts_from_csv`)

Portal files use Korean headers (`사용일자, 노선명, 역명, 승차총승객수, 하차총승객수, 등록일자`)
and are UTF-8 (with or without BOM) or CP949. The reader tries `utf-8-sig`, then `cp949`,
maps the headers to API field names, refuses files with unknown columns, and yields one
`DayExtract` per service date, so a yearly file becomes 365 partitions.

### 3.3 Synthetic generator (`synthetic.generate_day`)

600 stations (real line and station names, padded with `가상역NNN`). Traffic per station =
base size × day factor × small noise, seeded by date and station so the same day is always
identical. Day factors: weekday 1.0, Saturday ~0.72, Sunday ~0.55, public holiday ~0.5,
Seollal/Chuseok lower still. Commuter stations get busier on weekdays; hubs are 3–6× larger.
About 7.3 M boardings on a weekday, in line with real Seoul totals. Every chart made from it
is stamped "synthetic data".

## 4. Landing zone (`landing.py`)

```
data/landing/subway_ridership/use_date=2025-11-03/
    rows.jsonl        one JSON object per source row, UTF-8, exactly as received
    _manifest.json    use_date, source, row_count, expected_rows, sha256, landed_at, meta
```

* **Atomic write:** write to `.tmp-…`, then `os.replace` into place. If the day exists, the old
  folder is moved aside first and removed after the swap. A crash never leaves half a day.
* **Idempotent:** landing a day again replaces it.
* **Verified read:** `read_partition` recomputes the sha256 of `rows.jsonl` and refuses a file
  that does not match its manifest.
* The folder name `use_date=…` is Hive-style partitioning, which DuckDB, Spark and Athena read natively.

## 5. Gate 1: raw data contract (`contracts.validate`)

Runs on the landed records in Python, **before** anything reaches the warehouse.

| Check | Severity | Fails when |
|---|---|---|
| `schema_has_all_fields` | error | any of the 6 fields is missing from any row |
| `min_row_count` | error | fewer than 500 rows |
| `row_count_matches_source` | error | rows received ≠ `list_total_count` reported by the API |
| `use_date_matches_partition` | error | a row's `USE_YMD` is not the partition's date |
| `line_and_station_not_blank` | error | blank line or station name |
| `counts_are_non_negative_integers` | error | a count is missing, text, fractional or negative (`"1,234"` and `"1234.0"` are accepted) |
| `counts_below_sanity_ceiling` | error | a station reports more than 1,000,000 in a day (unit error) |
| `line_station_unique` | error | the same line + station appears twice |
| `few_stations_with_zero_traffic` | warn | more than max(5, 2 %) of stations report 0 in and 0 out |

On any error: an `ops.load_audit` row with `status='rejected'` and every check's result is
written, the partition is moved to `data/quarantine/`, and `ContractViolation` is raised.
The CLI exits with code 2; the Airflow task fails with `AirflowFailException` (no retry).

## 6. Bronze load (`warehouse.load_partition`)

```sql
BEGIN;
DELETE FROM raw.card_subway_stats WHERE _partition_date = :day;
INSERT INTO raw.card_subway_stats
  SELECT <6 fields as VARCHAR>, :day, :source, :load_id, now()
  FROM read_json('…/rows.jsonl', format='newline_delimited', columns={… all VARCHAR});
INSERT INTO ops.load_audit VALUES (… 'loaded' …);
COMMIT;   -- ROLLBACK on any error
```

* Everything is text in bronze; typing happens once, in staging, where it is tested.
* Lineage columns: `_partition_date`, `_source` (`seoul_openapi`, `csv:<file>`, `synthetic`),
  `_load_id` (uuid, also the audit key), `_loaded_at` (drives the incremental model).
* DuckDB's `read_json` streams the file directly, with no Python loop: ~14k rows/s end to end
  including the contract.

Tables in `warehouse.duckdb`:

| Schema.table | Grain | Written by |
|---|---|---|
| `raw.card_subway_stats` | line × station × day | loader |
| `ops.load_audit` | one load attempt | loader / contract |
| `ops.dbt_results` | one dbt node per build | `build_models` (also on failure) |
| `staging.stg_card_subway_stats` | line × station × day (view) | dbt |
| `reference.kr_public_holidays`, `reference.subway_lines` | seeds | dbt |
| `marts.*` | see §7 | dbt |

## 7. dbt project (`dbt/`)

### 7.1 Configuration

* `profiles.yml`: `type: duckdb`, `path: "{{ env_var('SEOUL_WAREHOUSE_PATH') }}"`, 4 threads.
* `dbt_project.yml`: staging → views in schema `staging`; marts → tables in `marts`; seeds → `reference`.
  The macro `generate_schema_name` makes those names exact (dbt would otherwise prefix them).
* Vars: `anomaly_baseline_days: 56`, `anomaly_ratio: 2.0`.

### 7.2 Models

```mermaid
flowchart LR
  raw[(raw.card_subway_stats)] --> stg[stg_card_subway_stats]
  hol[(kr_public_holidays)] --> dd[dim_date]
  stg --> dd
  stg --> ds[dim_station]
  lines[(subway_lines)] --> ds
  stg --> fct[fct_station_daily]
  dd --> fct
  fct --> sum[mart_daily_summary]
  fct --> ld[mart_line_daily]
  ds --> ld
  fct --> prof[mart_station_profile]
  ds --> prof
  fct --> an[mart_station_anomalies]
```

| Model | Grain | Logic |
|---|---|---|
| `stg_card_subway_stats` | station × day | `strptime` date, trim names, strip commas and cast counts, `station_key = md5(line‖station)`, keep the newest row per key with `qualify row_number() … = 1` |
| `dim_date` | day | date spine from first to last day; ISO week and weekday; holiday name from the seed (two names on one date are joined); `day_type` = holiday > weekend > weekday |
| `dim_station` | line × station | first/last seen, English line name, group and colour from the seed (`Unknown` if missing), `is_active` = seen in the last 30 days |
| `fct_station_daily` | station × day | **incremental**, `delete+insert` on `(service_date, station_key)`; adds `day_type`, `total_traffic`, `net_inflow = alightings − boardings` |
| `mart_daily_summary` | day | city totals, stations reporting, same weekday last week, week-over-week %, 7-day average |
| `mart_line_daily` | line × day | totals per line with line metadata |
| `mart_station_profile` | station | last 90 days: average weekday / weekend / holiday traffic, weekend-to-weekday ratio, weekday rank |
| `mart_station_anomalies` | station × day (only unusual ones) | see §7.4 |

### 7.3 The incremental fact table

```sql
{% if is_incremental() %}
where service_date in (
    select distinct service_date from stg
    where loaded_at > (select coalesce(max(loaded_at), '1900-01-01') from {{ this }}))
{% endif %}
```

The filter selects **days**, not rows: every day that has any row loaded after the last
build is rebuilt whole, then `delete+insert` replaces those days. This handles the two
cases a timestamp filter on rows alone gets wrong: a day re-loaded later (the old rows must
go) and a day that lost a station on re-load. A change to the model's logic needs
`seoul-pipeline build --full-refresh`.

### 7.4 Anomaly detection

For each station and day type, the baseline is the **median** traffic over the previous 56
days (a `RANGE` window on the date, so gaps do not stretch it). A day is listed when it is at
least 2× or at most ½ of the baseline, the baseline has at least 4 days and at least 500
people (tiny stations are noisy). The median is used instead of the mean so that one
earlier spike does not raise the baseline and hide the next one.

### 7.5 Tests

| Test | Kind | Severity | Catches |
|---|---|---|---|
| `unique_combination` on staging, fact and line mart | generic (custom macro) | error | duplicates |
| `not_null`, `unique` on keys | generic | error | broken keys |
| `between` 0–1,000,000 on counts, 0–2,000,000 on total | generic (custom macro) | error | unit errors that slipped through |
| `relationships` fact → `dim_date`, fact → `dim_station` | generic | error | orphan rows |
| `relationships` `dim_station.line_name` → `subway_lines` | generic | **warn** | a new line Seoul added |
| `accepted_values` on `day_type` | generic | error | logic errors |
| `assert_station_count_not_dropping` | singular | error | partial publish (< 90 % of the 14-day median station count) |
| `assert_no_missing_days` | singular | warn | gaps in the calendar |
| `assert_daily_totals_plausible` | singular | warn | city total outside 1–15 M, or boardings and alightings more than 15 % apart |
| source freshness on `_partition_date` | freshness | warn > 4 days, error > 7 days | the feed stopped |
| `staging_parses_numbers_with_commas_and_keeps_latest_load` | unit test | — | casting and de-duplication |
| `daily_summary_week_over_week` | unit test | — | the lag(7) comparison |

`dbt build` runs seeds, models and tests in dependency order and stops downstream models
when an upstream test fails. `build_models` saves `target/run_results.json` into
`ops.dbt_results` in a `finally` block, so a failed build is still visible on the dashboard.

## 8. Publish (`publish.publish`)

1. `CHECKPOINT` the warehouse (flushes DuckDB's write-ahead log into the main file).
2. Copy it to `.serving.duckdb.<random>.tmp` in the same folder.
3. `os.replace(tmp, serving.duckdb)`: atomic on POSIX and Windows, so a reader sees either the old or the new file.

Publish only runs after `dbt build` succeeded, so a failed test leaves yesterday's good copy in place.

## 9. Airflow DAG (`airflow/dags/seoul_subway_daily.py`)

| Setting | Value | Why |
|---|---|---|
| schedule | `0 7 * * *` Asia/Seoul | once a day, after Seoul's overnight publish |
| start_date / catchup | `PIPELINE_START_DATE`, `PIPELINE_CATCHUP` | catch-up = backfill through Airflow |
| `max_active_runs` | 1 | one DuckDB writer |
| default retries | 2 × 5 min | transient errors |
| params | `source` (`api`/`synthetic`), `target_date` | manual runs for a given day |

| Task | Retries | Does | On failure |
|---|---|---|---|
| `extract_and_land` | 6, hourly | target day = logical date − 3 days; fetch and land | `NoDataYet` → retried until published |
| `validate_and_load` | 0 | contract, then bronze load | `AirflowFailException`: no retry, partition in quarantine |
| `dbt_build` | 1 | `dbt build` | serving copy unchanged |
| `publish` | default | atomic copy; outlet `Asset("file:///opt/airflow/data/serving.duckdb")` | — |
| `check_freshness` | 0 | `dbt source freshness`; **skipped** when the run's logical date is more than a day old (a backfill run loads old data by design) | fails when the newest day is > 7 days old |

The asset outlet lets another DAG (for example a report) be scheduled on "serving updated"
instead of on a clock.

## 10. Dashboard (`dashboard/app.py`, `queries.py`)

* Opens `serving.duckdb` **read-only** (env `SERVING_DB`). The connection is cached with `st.cache_resource`, keyed by the file's modification time, so a new publish (a new file swapped in) opens a fresh connection.
* All SQL is in `queries.py`, so it is unit tested without Streamlit.
* Header: latest day, 4 KPIs (boardings with change vs the same weekday last week, 7-day average, stations reporting, busiest station), a period filter in the sidebar, and a banner when any row came from the synthetic source.
* Tabs: **Overview** (daily trend with 7-day average, weekday vs weekend vs holiday profile), **Lines** (totals and shares), **Stations** (top 20, one station's history), **Unusual days** (anomaly table), **Data quality** (last loads, last dbt results, failing checks).

## 11. Docker

| Service | Image | Notes |
|---|---|---|
| `postgres` | postgres:16 | Airflow metadata only |
| `airflow` | `docker/airflow.Dockerfile` (apache/airflow:3.1.8-python3.12) | `airflow standalone`, LocalExecutor; dbt in `/opt/airflow/dbt-venv`; `./data` mounted at `/opt/airflow/data`; UI on 8080 with no login (local use only) |
| `dashboard` | `docker/dashboard.Dockerfile` (python:3.12-slim) | Streamlit on 8501, mounts `./data` read-only |
| `demo` (profile `demo`) | dashboard image (it includes dbt) | runs `seoul-pipeline backfill --start 2025-06-01 --end 2025-11-30 --source synthetic` so the dashboard has data without a key |

## 12. CI (`.github/workflows/ci.yml`)

1. **pipeline** (Python 3.11 and 3.12): `ruff check`, `ruff format --check`, `dbt parse`, `pytest` with coverage (includes dbt builds and the dashboard AppTest).
2. **airflow-dag**: installs Airflow 3.1.8 with the official constraints file and runs `pytest -m airflow` (DAG imports, task order, retries, schedule).
3. **docker**: `docker compose build airflow dashboard`.

## 13. Error handling summary

| Exception | Raised by | Handled by |
|---|---|---|
| `NoDataYet` | API client | Airflow retry (hourly × 6) |
| `SeoulApiError` | API client | Airflow retry (default) |
| `ContractViolation` | contract | quarantine + audit; CLI exit 2; Airflow fail, no retry |
| `ValueError` (checksum) | `read_partition` | fails loudly; re-land the day |
| `DbtFailed` | `run_dbt` | results still saved; publish skipped |
