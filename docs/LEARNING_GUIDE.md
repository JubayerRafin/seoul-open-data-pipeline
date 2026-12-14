# Learning guide: how the Seoul Open Data Pipeline works

This guide explains every part of the project from the ground up: the ideas behind it, why
each tool was picked, how each file works, and how it was measured. Read it start to finish
once, then use it as a reference. Section 18 lists the questions an interviewer is likely to
ask, with answers drawn from this project.

You do not need to know Airflow or dbt before reading. You do need basic Python and SQL.

## Contents

1. [What the project does](#1-what-the-project-does)
2. [Background ideas you need first](#2-background-ideas-you-need-first)
3. [Choosing the method: the research step](#3-choosing-the-method-the-research-step)
4. [The data source](#4-the-data-source)
5. [The journey of one day of data](#5-the-journey-of-one-day-of-data)
6. [Extract: the API client, the CSV reader and synthetic data](#6-extract-the-api-client-the-csv-reader-and-synthetic-data)
7. [The landing zone](#7-the-landing-zone)
8. [Gate 1: the raw data contract](#8-gate-1-the-raw-data-contract)
9. [The bronze load and idempotency](#9-the-bronze-load-and-idempotency)
10. [DuckDB](#10-duckdb)
11. [dbt: models, layers and the star schema](#11-dbt-models-layers-and-the-star-schema)
12. [Incremental models](#12-incremental-models)
13. [Gate 2: dbt tests, unit tests and freshness](#13-gate-2-dbt-tests-unit-tests-and-freshness)
14. [Anomaly detection with window functions](#14-anomaly-detection-with-window-functions)
15. [Publishing safely](#15-publishing-safely)
16. [Airflow: the DAG](#16-airflow-the-dag)
17. [The dashboard, Docker, tests and CI](#17-the-dashboard-docker-tests-and-ci)
18. [Evaluation: how the project was measured](#18-evaluation-how-the-project-was-measured)
19. [Interview questions and answers](#19-interview-questions-and-answers)
20. [Glossary](#20-glossary)
21. [Exercises to go further](#21-exercises-to-go-further)

---

## 1. What the project does

Seoul publishes, every day, how many people tapped their transit card in (boarded) and out
(alighted) at every subway station. The project:

1. **downloads** each new day from Seoul's Open API (or reads the portal's CSV files for history),
2. **keeps an exact copy** of what was received,
3. **checks** it against a list of rules and refuses bad days,
4. **loads** good days into a database,
5. **models** the raw rows into clean analytics tables with dbt,
6. **tests** those tables,
7. **publishes** a read-only copy for a dashboard,
8. does all of this **automatically every morning** with Airflow, retrying what can heal.

It is a *batch* pipeline: it handles a day at a time, not each tap as it happens.

What a reviewer should take away: the project shows the everyday problems of data
engineering (late data, bad data, re-runs, backfills, schema changes, concurrent readers) and a
standard, tested answer to each.

## 2. Background ideas you need first

### 2.1 ETL and ELT

* **ETL** (extract, transform, load): clean the data in a program, then load the clean result.
* **ELT** (extract, load, transform): load the raw data first, then transform it *inside the
  database* with SQL.

ELT became the norm because databases are now fast and cheap, SQL is easy to review, and keeping
raw data lets you re-transform it later when logic changes. This project is ELT with one
addition: a cheap check *before* the load (the contract), so garbage never enters at all.

### 2.2 Batch, partitions and the "logical date"

A **partition** is a slice of data you process as one unit. Here it is one service day.
Everything is keyed by that day: the landing folder `use_date=2025-11-03`, the bronze column
`_partition_date`, the incremental model's `service_date`.

Airflow's **logical date** is the time slot a run is *for*, not when it actually runs. A run for
logical date 2025-11-06 might execute on 2025-11-06 at 07:00, or a month later during a backfill.
Our run for logical date D loads service day D − 3, because Seoul publishes three days late.

### 2.3 Idempotency

An operation is **idempotent** if doing it twice has the same effect as doing it once. In
pipelines this is the most important property: tasks fail and get retried, people re-run days
by hand, backfills overlap. If a re-run adds duplicate rows, every number downstream is wrong.

The standard way to get it, used everywhere here: **replace the whole partition**
(delete the day, insert the day, in one transaction), never "append".

### 2.4 The medallion layers

A common naming for layers of data:

| Layer | Here | Meaning |
|---|---|---|
| Landing | `data/landing/…` | files exactly as received |
| Bronze | `raw.card_subway_stats` | raw data inside the database, plus lineage columns |
| Silver | `staging.stg_card_subway_stats` | typed, cleaned, de-duplicated |
| Gold | `marts.*` | business tables: facts, dimensions, summaries |

### 2.5 Facts and dimensions (star schema)

* A **fact table** holds measurements at a fixed **grain** (the level of detail of one row).
  `fct_station_daily`: one row per station per day, with boardings and alightings.
* **Dimension tables** describe the things in the facts. `dim_station` (line, English name,
  colour), `dim_date` (weekday, holiday name, day type).

The fact sits in the middle and the dimensions around it, like a star. Queries join the fact
to dimensions and group by dimension columns ("total boardings by line on holidays").

**Always say the grain** when you describe a table. Most data bugs are grain bugs: joining two
tables at different grains multiplies rows.

### 2.6 Data quality dimensions

When people talk about data quality they usually mean these:

| Dimension | Question | Example check here |
|---|---|---|
| Completeness | Is anything missing? | row count ≥ 500; no missing days; station count not dropping |
| Validity | Are values allowed? | counts are non-negative integers; day type in a fixed list |
| Uniqueness | Any duplicates? | one row per line + station + day |
| Consistency | Do related things agree? | every fact row has a station and a date; boardings ≈ alightings city-wide |
| Accuracy | Are values plausible? | no station above 1,000,000 a day |
| Timeliness | Is it fresh? | newest day no older than 7 days |

## 3. Choosing the method: the research step

The full comparison is in [RESEARCH.md](RESEARCH.md). In short:

* **Dataset:** daily subway ridership won over bike rentals and housing prices because it has a real
  daily feed with a known lag (so scheduling, late data and backfills are real problems), two
  access paths (API for daily loads, CSV for history), clear rules to test, and questions people
  care about.
* **Airflow** because it is very common in Korean data-engineering job posts.
* **dbt** because it is the standard way to write SQL transformations with dependencies, tests,
  documentation and lineage.
* **DuckDB** because it is a fast analytical database in a single file, with no server, which keeps
  the project runnable on a laptop.
* **Streamlit** because the dashboard and its queries stay in Python and can be tested.

The habit to show in an interview: *you wrote down requirements first, compared options against
them, and recorded the trade-offs you accepted.*

## 4. The data source

Dataset **OA-12914**, "서울시 지하철 호선별 역별 승하차 인원 정보". Open API service
`CardSubwayStatsNew`:

```
http://openapi.seoul.go.kr:8088/{KEY}/json/CardSubwayStatsNew/{start}/{end}/{YYYYMMDD}
```

A response:

```json
{"CardSubwayStatsNew": {
   "list_total_count": 603,
   "RESULT": {"CODE": "INFO-000", "MESSAGE": "정상 처리되었습니다"},
   "row": [{"USE_YMD": "20251103", "SBWY_ROUT_LN_NM": "2호선", "SBWY_STNS_NM": "강남",
            "GTON_TNOPE": 98213, "GTOFF_TNOPE": 101544, "REG_YMDT": "20251106"}, …]}}
```

Things that shape the design:

* **At most 1,000 rows per request**, so the client pages with `start`/`end`.
* **`INFO-200` means "no data"**: for a recent date it almost always means "not published yet".
  That is a reason to retry later, not an error.
* **The key `sample`** works without an account but serves only rows 1–5.
* **Counts may arrive as numbers or strings**, sometimes with commas in the CSV files.
* **CSV files** use Korean headers and may be encoded in CP949 (an older Korean Windows
  encoding) rather than UTF-8.

## 5. The journey of one day of data

Follow service day 2025-11-03 through the system:

```
07:00 KST on 2025-11-06 (logical date 2025-11-06)
  extract_and_land   → GET pages 1–1000 … → data/landing/subway_ridership/use_date=2025-11-03/
                        rows.jsonl (603 lines) + _manifest.json (sha256, expected_rows=603)
  validate_and_load  → read files, verify sha256, run 9 checks → all pass
                        → BEGIN; DELETE day; INSERT 603 rows; INSERT audit; COMMIT
  dbt_build          → seeds → stg view → dim_date, dim_station → fct (only 2025-11-03 rebuilt)
                        → summaries, anomalies → 29 data tests + unit tests
  publish            → CHECKPOINT → copy → os.replace → data/serving.duckdb
  check_freshness    → newest day is 3 days old → pass
Dashboard (next page load) → reads serving.duckdb → shows 2025-11-03
```

Keep this picture in mind; every section below zooms into one line of it.

## 6. Extract: the API client, the CSV reader and synthetic data

### 6.1 One shape for every source (`sources/__init__.py`)

Every source returns a `DayExtract`:

```python
@dataclass
class DayExtract:
    use_date: date
    source: str  # "seoul_openapi", "csv:<file>", "synthetic"
    records: list[dict]  # rows with the API's own field names
    expected_rows: int | None
    meta: dict
```

Because all sources produce the same shape, nothing after extract cares where data came from.
This is the **adapter pattern**: each source adapts its format to one common interface.

### 6.2 The API client (`sources/seoul_api.py`)

```python
while total is None or start <= total:
    url = _page_url(base_url, api_key, start, start + page_size - 1, use_date)
    block = _unwrap(_get_json(session, url, retries, backoff_s, timeout_s))
    total = int(block.get("list_total_count", 0))
    ...
    start += page_size
```

Three ideas:

1. **Pagination.** Keep asking for the next 1,000 rows until `start` passes the total the API reported.
2. **Retry with exponential back-off.** HTTP 429 (too many requests), 5xx (server errors), timeouts and
   connection errors are *transient*: they usually go away. The client waits 2 s, 4 s, 8 s between
   attempts. Doubling the wait avoids hammering a struggling server. Other errors (like 404) are not
   transient and fail at once.
3. **Translate the API's own codes into exceptions** (`_unwrap`): `INFO-200` → `NoDataYet`,
   anything else that is not `INFO-000` → `SeoulApiError`. The caller (Airflow) then decides: retry
   `NoDataYet` hourly; fail on the rest.

The client also keeps `list_total_count` as `expected_rows`. Later, the contract compares it with the
rows actually received. This catches a silent truncation: if page 1 arrived and page 2 failed quietly,
we would otherwise load 1,000 of 1,600 rows and never know.

There are two layers of retry, on purpose: the client retries quickly (seconds) for blips; Airflow
retries slowly (hours) for "not published yet". Each layer handles the time scale it is good at.

### 6.3 The CSV reader (`sources/csv_files.py`)

For backfills, one CSV from the portal holds a month or a year. The reader:

* tries `utf-8-sig` (UTF-8, removing a byte-order mark if present), then `cp949`;
* maps Korean headers to the API's names (`사용일자 → USE_YMD`, `승차총승객수 → GTON_TNOPE`, …);
* **refuses unknown columns** instead of ignoring them, because an unknown column usually means the
  format changed and the mapping might be wrong;
* groups rows by date and yields one `DayExtract` per day.

So a yearly file becomes 365 independent partitions that go through the same contract as API data.

### 6.4 Synthetic data (`sources/synthetic.py`)

The build machine could not reach Seoul's servers, and CI should never depend on a key or the
network. So there is a third source that produces realistic data with the exact same schema.

* 600 stations with real line and station names (padded with `가상역NNN`, "virtual station").
* Each station has a base size; hubs like 강남 and 잠실 are 3–6× larger.
* A **day factor** scales everything: weekdays 1.0, Saturday lower, Sunday lower still, public holidays
  and Seollal/Chuseok lowest. Commuter stations drop more at weekends.
* Small noise per station-day, **seeded by the date and station**, so the same day always gives
  identical numbers. Determinism matters: tests and benchmarks are reproducible.

Every chart and the dashboard label synthetic data clearly. Presenting synthetic numbers as real
would be dishonest; presenting them as a test fixture is standard practice.

## 7. The landing zone

`landing.py` writes each day as:

```
data/landing/subway_ridership/use_date=2025-11-03/
    rows.jsonl        # one JSON object per line, exactly the records received
    _manifest.json    # source, row_count, expected_rows, sha256 of rows.jsonl, landed_at
```

Why keep files at all, when they go into the database a second later?

* **Replay.** If the loader or a model has a bug, you can rebuild everything from these files without
  calling the API again (`seoul-pipeline replay`). APIs change, rate-limit and sometimes delete history.
* **Audit.** You can prove exactly what you received and when.
* **Debugging.** When a check fails, the exact input is on disk (in quarantine).

### 7.1 Atomic writes

A crash halfway through writing must not leave half a day that looks complete. The writer:

1. writes everything into a temporary folder `.tmp-use_date=…-<random>`;
2. if the day already exists, moves the old folder aside;
3. `os.replace(tmp, final)`: a **rename**, which the operating system performs atomically;
4. removes the old folder.

A reader either sees the old complete folder or the new complete folder, never a mix.

### 7.2 Checksums

The manifest stores the SHA-256 hash of `rows.jsonl`. `read_partition` recomputes it and refuses a
file that changed. This guarantees the landing zone stays "what the source sent".

### 7.3 Hive-style folder names

`use_date=2025-11-03` is the Hive partitioning convention. Tools like DuckDB, Spark and Athena
understand it: `read_json('landing/*/*/rows.jsonl', hive_partitioning=true)` turns the folder name
into a column. Following conventions makes data easier to use with other tools later.

## 8. Gate 1: the raw data contract

A **data contract** is an explicit list of what the data must look like. `contracts.validate`
checks each day *before* it touches the warehouse:

| Check | Severity | Why it exists |
|---|---|---|
| `schema_has_all_fields` | error | a renamed or dropped column breaks everything downstream |
| `min_row_count` | error | an empty or tiny day is never real (Seoul has ~600 stations) |
| `row_count_matches_source` | error | catches truncated downloads |
| `use_date_matches_partition` | error | the API or a CSV returned rows for a different date |
| `line_and_station_not_blank` | error | rows without a key cannot be joined |
| `counts_are_non_negative_integers` | error | negative or text counts; `"1,234"` and `"1234.0"` are accepted |
| `counts_below_sanity_ceiling` | error | a busy hub has ~100k a day; > 1,000,000 means a unit error |
| `line_station_unique` | error | duplicates double-count |
| `few_stations_with_zero_traffic` | warn | a few closed stations are normal, many are suspicious |

Each check reports **how many rows** break it, not just pass/fail, so the error message says
"`counts_are_non_negative_integers` (14 rows)". Good error messages save hours at 7 a.m.

**What happens on failure** (`pipeline.validate_and_load`):

1. an audit row `status='rejected'` with every check's result goes into `ops.load_audit`;
2. the partition folder moves to `data/quarantine/`;
3. `ContractViolation` is raised: the CLI exits with code 2, the Airflow task fails *without retry*.

Why no retry? Retrying is for problems that heal by themselves. A file with negative counts will
have negative counts in an hour too. Retrying only delays the alert.

### 8.1 Why check in Python before loading, when dbt also tests?

| | Contract (Gate 1) | dbt tests (Gate 2) |
|---|---|---|
| Runs on | one day's raw records | the modelled tables, all days |
| Asks | "is this file usable?" | "is the model correct and consistent?" |
| Catches | anything visible in the file alone | problems only visible across days or tables |
| Cost | ~0.05 s | ~6 s (dbt start-up) |
| On failure | the bad day never enters | the build fails; serving copy not replaced |

The evaluation shows why you need both: 9 faults were stopped by the contract, but a *partial
publish* (85 % of stations, every row valid) passes the contract and is only caught by a dbt test
that compares the station count to previous days.

## 9. The bronze load and idempotency

`warehouse.load_partition`:

```sql
BEGIN TRANSACTION;
DELETE FROM raw.card_subway_stats WHERE _partition_date = '2025-11-03';
INSERT INTO raw.card_subway_stats
  SELECT "USE_YMD" AS use_ymd, …, '2025-11-03'::DATE, 'seoul_openapi', '<load_id>', now()
  FROM read_json('…/rows.jsonl', format = 'newline_delimited', columns = {…: 'VARCHAR'});
INSERT INTO ops.load_audit VALUES (…, 'loaded', …);
COMMIT;
```

Points to understand:

* **Delete-then-insert in one transaction** makes the load idempotent and atomic: if the insert fails,
  the rollback restores the old day. Re-running the day replaces it.
* **Everything is text (`VARCHAR`) in bronze.** The load never fails on a surprising type. Converting
  types is done once, in the staging model, where it is tested. "Load raw, type later" is a common
  ELT rule.
* **Lineage columns**: `_partition_date`, `_source`, `_load_id` (a UUID that also keys the audit row),
  `_loaded_at`. With them you can answer "where did this number come from, and when?".
* **`read_json` reads the file inside DuckDB**, with no Python loop over rows. That is why load
  throughput is ~14,000 rows per second including the contract.

## 10. DuckDB

DuckDB is an **in-process analytical database**: a library, like SQLite, but built for analytics.

* **In-process:** no server to install; the database is one file (`warehouse.duckdb`).
* **Columnar storage:** values of one column are stored together, so `sum(boardings)` reads only that
  column, and similar values compress well (101 MB of raw JSON became a 27 MB warehouse).
* **Vectorised execution:** it processes batches of values at a time, using the CPU efficiently.

That is why a full rebuild of 3 years of data takes about 7 seconds on a laptop.

**The one constraint you must design around:** a DuckDB file can have **one writer process** at a
time. If the dashboard held the warehouse open while the pipeline wanted to write, one would block.
Two design choices solve this:

1. Airflow runs one DAG run at a time (`max_active_runs=1`), so the pipeline never writes twice at once.
2. The dashboard never opens the warehouse: it reads `serving.duckdb`, a copy (section 15).

When would you move off DuckDB? When many people or services need to write concurrently, or data
outgrows one machine. Then Postgres (moderate size, many users) or a cloud warehouse (BigQuery,
Snowflake). The dbt models would move with few changes, since they are mostly standard SQL.

## 11. dbt: models, layers and the star schema

### 11.1 What dbt is

dbt (data build tool) lets you write each table as a `SELECT` statement in a `.sql` file. dbt:

* works out the **order** from `{{ ref('other_model') }}` calls (a dependency graph, or DAG);
* wraps your `SELECT` in the right `CREATE TABLE/VIEW AS` (the **materialization**);
* runs **tests** written in YAML or SQL;
* generates documentation and lineage graphs.

`dbt build` does seeds, models and tests in dependency order, and skips models downstream of a failed test.

### 11.2 Project configuration

* `profiles.yml` says how to connect: `type: duckdb`, path from the env var `SEOUL_WAREHOUSE_PATH`.
  The pipeline passes that variable when it calls dbt, so the same project works locally, in tests and in Docker.
* `dbt_project.yml`: staging models are **views** in schema `staging`; marts are **tables** in `marts`;
  seeds go to `reference`. A small macro, `generate_schema_name`, keeps those names exact (by default dbt
  would prefix them, like `main_staging`).

Why views for staging and tables for marts? A view costs nothing to build and is always current, which is
fine for a thin cleaning layer. Marts are queried often by the dashboard, so they are stored as tables.

### 11.3 Seeds

Seeds are small CSV files dbt loads as tables:

* `kr_public_holidays.csv`: Korean public holidays 2015–2030, generated with the `holidays` Python
  library by `scripts/generate_holiday_seed.py` (303 rows). Includes lunar holidays and substitute holidays.
* `subway_lines.csv`: each line's Korean name, English name, group and colour.

Reference data that rarely changes and needs review belongs in seeds, in git.

### 11.4 The staging model

```sql
select
    md5(line_name || '|' || station_name) as station_key, *
from typed
qualify row_number() over (partition by service_date, line_name, station_name
                           order by loaded_at desc) = 1
```

Before that, `typed` converts text to types: `strptime(use_ymd, '%Y%m%d')::date`, trims names, and
`round(replace(gton_tnope, ',', '')::double)::bigint` turns `"1,234"` or `"1234.0"` into `1234`.

* **Surrogate key:** `station_key` is a hash of line and station. The same station name on two lines
  (환승역, transfer stations like 시청 on lines 1 and 2) is **two** keys, because Seoul reports them separately.
* **`QUALIFY`** filters on a window function's result (like `HAVING` for windows). Here it keeps only the
  newest row per station and day: a second guard against duplicates even though the loader already replaces days.

### 11.5 The marts

* `dim_date` builds a **date spine** (every day from first to last, even days with no data) with
  `generate_series`, joins holidays and sets `day_type`: holiday beats weekend beats weekday.
  A spine is how you find *missing* days: you cannot find a missing row by looking only at rows that exist.
* `dim_station` adds English names and colours from the seed (`coalesce` to `Unknown` and grey for an unknown line), and `is_active`.
* `fct_station_daily` is the fact table (next section).
* `mart_daily_summary` sums per day and computes week-over-week change with `lag(boardings, 7)`, comparing
  Monday with last Monday because ridership has a strong weekly cycle. Comparing with yesterday would show a
  "−40 %" every Saturday.
* `mart_line_daily` totals per line.
* `mart_station_profile` averages each station over the last 90 days by day type and computes a
  weekend-to-weekday ratio: below 0.5 is a commuter station (offices), above 1 a leisure station.
* `mart_station_anomalies` is section 14.

## 12. Incremental models

A normal table model is rebuilt from scratch every run. With years of history that wastes time, so
`fct_station_daily` is **incremental**: each run only processes what changed.

```sql
{{ config(materialized='incremental', incremental_strategy='delete+insert',
          unique_key=['service_date', 'station_key']) }}
...
{% if is_incremental() %}
where service_date in (
    select distinct service_date from {{ ref('stg_card_subway_stats') }}
    where loaded_at > (select coalesce(max(loaded_at), '1900-01-01') from {{ this }}))
{% endif %}
```

* The first run (or `--full-refresh`) builds everything; `is_incremental()` is false.
* Later runs find the **days** that have rows loaded after the newest `loaded_at` already in the table,
  rebuild those days completely, and `delete+insert` replaces them by the unique key.

Why filter on *days* rather than rows? Consider re-loading 2025-10-01 because Seoul corrected it, and the
correction removed a station. A row-level filter would insert the new rows but leave the removed station's old
row in place. Rebuilding whole days removes it. **Always think about what happens when old data is corrected.**

Why `loaded_at` rather than `service_date > max(service_date)`? Because a late correction for an old day has an
old service date but a new load time. Filtering on service date would miss it.

The cost: if you change the model's *logic*, old rows were built with the old logic. You must run
`seoul-pipeline build --full-refresh`. This is the standard trade-off of incremental models.

Result in the benchmark: the daily run stays ~5 s whether there are 30 days or 3 years of history.

## 13. Gate 2: dbt tests, unit tests and freshness

### 13.1 Generic tests (YAML)

Declared on columns or models, reusable:

```yaml
- name: station_key
  data_tests:
    - not_null
    - relationships: {arguments: {to: ref('dim_station'), field: station_key}}
```

dbt turns each into a query that returns the **failing rows**; zero rows means pass. Built-in ones used here:
`unique`, `not_null`, `relationships` (foreign key), `accepted_values`. Two custom generic tests live in
`macros/generic/`: `unique_combination` (several columns together are unique) and `between` (a range).

### 13.2 Singular tests (SQL files in `dbt/tests/`)

A query that returns rows when something is wrong:

* `assert_station_count_not_dropping` (**error**): a day with fewer than 90 % of the median station count of
  the previous 14 days. This is what catches a partial publish.
* `assert_no_missing_days` (warn): days in the date spine with no fact rows.
* `assert_daily_totals_plausible` (warn): city total outside 1–15 million, or boardings and alightings more than
  15 % apart (almost everyone who taps in taps out somewhere the same day).

### 13.3 Severity

`error` fails the build; `warn` is reported but the build continues. The `relationships` test from
`dim_station.line_name` to the lines seed is a **warning**: if Seoul opens a new line, that is real data, not
bad data. We want to notice it, not stop the pipeline. Choosing severity is a judgment call: *would a person
want the dashboard to stop updating because of this?*

### 13.4 Unit tests

Data tests check real data; **unit tests** check SQL logic on small fixed inputs:

```yaml
unit_tests:
  - name: staging_parses_numbers_with_commas_and_keeps_latest_load
    model: stg_card_subway_stats
    given:
      - input: source('raw', 'card_subway_stats')
        rows:
          - {use_ymd: "20251103", sbwy_rout_ln_nm: " 2호선 ", gton_tnope: "1,234", _loaded_at: "2025-11-06 01:00:00", …}
          - {use_ymd: "20251103", sbwy_rout_ln_nm: "2호선",   gton_tnope: "99",    _loaded_at: "2025-11-05 01:00:00", …}
    expect:
      rows: [{line_name: "2호선", boardings: 1234, …}]
```

It proves three things at once: commas are parsed, spaces are trimmed, and only the newest load survives.
The second unit test proves week-over-week compares against the same weekday.

### 13.5 Source freshness

```yaml
loaded_at_field: cast(_partition_date as timestamp)
freshness:
  warn_after: {count: 4, period: day}
  error_after: {count: 7, period: day}
```

`dbt source freshness` checks the newest partition date. Normal lag is 3 days, so 4 days warns and 7 days
errors. This catches the most dangerous failure: **nothing fails, but nothing new arrives** (the DAG was paused,
or the source stopped). Without it, the dashboard would silently show old data.

### 13.6 Keeping test results

`pipeline.build_models` saves dbt's `run_results.json` into `ops.dbt_results` in a `finally` block, so results are
kept *even when the build fails*. The dashboard's Data quality tab reads them. Observability means a person can
see what happened without reading logs.

## 14. Anomaly detection with window functions

Goal: list station-days that are far from that station's normal, like a concert at 종합운동장 or a disruption.

```sql
median(total_traffic) over (
    partition by station_key, day_type
    order by service_date
    range between interval 56 day preceding and interval 1 day preceding
) as baseline_traffic
```

Read it piece by piece:

* `partition by station_key, day_type`: compare a station only with itself, and a Saturday only with other
  weekend days (otherwise every weekend looks like a drop).
* `order by service_date range between 56 days preceding and 1 day preceding`: the previous 8 weeks,
  **excluding today** (today must not be part of its own baseline).
* `RANGE` (by date) rather than `ROWS` (by count): if days are missing, the window still means "8 weeks"
  rather than "the last N rows, however old".
* `median` rather than `avg`: one earlier spike would pull an average up and hide the next spike;
  the median ignores single outliers. This is a **robust statistic**.

A day is listed when traffic ≥ 2 × baseline or ≤ ½ × baseline, the baseline has at least 4 days, and at least
500 people (small stations swing a lot in relative terms). The thresholds are dbt variables, so they can be tuned
without editing SQL.

This is deliberately simple and explainable. An interviewer may ask about better methods: seasonal decomposition
(STL), z-scores on log traffic, or Prophet-style forecasting. A good answer: start simple and explainable, measure
precision on real data, then add complexity only if the simple rule misses things that matter.

## 15. Publishing safely

`publish.py`:

```python
with duckdb.connect(str(warehouse_path)) as con:
    con.execute("CHECKPOINT")
tmp = serving_path.with_name(f".{serving_path.name}.{uuid}.tmp")
shutil.copy2(warehouse_path, tmp)
os.replace(tmp, serving_path)
```

* **`CHECKPOINT`** writes DuckDB's write-ahead log (recent changes kept in a side file) into the main file,
  so the copy is complete.
* **Copy to a temporary name in the same folder**, then **`os.replace`**: an atomic rename. A dashboard opening
  the file sees either the old or the new database, never half of one.
* **Publish runs only after `dbt build` succeeds.** If a test fails, users keep seeing yesterday's good data.
  This is the **write-audit-publish** pattern: write somewhere private, test it, then expose it.

The dashboard caches its connection keyed by the file's modification time, so after a publish it opens the new file.

## 16. Airflow: the DAG

### 16.1 What Airflow is

Airflow runs **workflows defined in Python** on a schedule. A workflow is a **DAG** (directed acyclic graph):
tasks with dependencies and no cycles. Airflow's **scheduler** creates a **DAG run** for each time slot; each
task runs, and on failure is retried according to its settings. The web UI shows every run, task, log and retry.

Airflow 3 (used here) introduced the **Task SDK** (`from airflow.sdk import dag, task`) and **assets**
(formerly datasets) for data-aware scheduling.

### 16.2 The DAG file is thin on purpose

```python
@dag(dag_id="seoul_subway_daily", schedule="0 7 * * *", catchup=True, max_active_runs=1, …)
def seoul_subway_daily():
    @task(retries=6, retry_delay=timedelta(hours=1))
    def extract_and_land() -> str: ...
    @task(retries=0)
    def validate_and_load(partition: str) -> dict: ...
    ...
    check_freshness(publish(dbt_build(validate_and_load(extract_and_land()))))
```

Each task calls one function from `pipeline.py`. All logic is in the package, so it is tested without Airflow
and also runs from the CLI. The DAG only says *order, schedule and failure policy*. That is a common best practice:
DAG files are parsed often by the scheduler and should be light.

`@task` functions pass small values (a path, a dict) through **XCom**, Airflow's way of passing results between
tasks. Never pass large data through XCom; pass a pointer (here, the partition's path).

### 16.3 Scheduling and catch-up

* `schedule="0 7 * * *"` with the `Asia/Seoul` timezone: every day at 07:00 Seoul time.
* `start_date` + `catchup=True`: when the DAG is turned on, Airflow creates a run for every missed day since the
  start date. That is a **backfill through Airflow**.
* `max_active_runs=1`: those catch-up runs go one at a time, because DuckDB has one writer.

### 16.4 Retries match the failure

| Task | Retries | Reason |
|---|---|---|
| `extract_and_land` | 6, every hour | the day may not be published yet |
| `validate_and_load` | 0, and `AirflowFailException` | bad data does not fix itself; alert now |
| `dbt_build` | 1 | a transient file lock or similar |
| `check_freshness` | 0, **skipped** for old logical dates | a backfill run loads old data by definition |

`AirflowFailException` tells Airflow "fail now, ignore remaining retries". `AirflowSkipException` marks a task
skipped rather than failed.

### 16.5 Params and assets

* **Params** `source` and `target_date` let you trigger a run by hand for a specific day or with synthetic data.
* The `publish` task has an **outlet** `Asset("file:///opt/airflow/data/serving.duckdb")`. Another DAG (say, a
  weekly report) can be scheduled on that asset, so it runs when new data is published rather than at a fixed hour.

### 16.6 Why dbt runs as a subprocess

Airflow and dbt each pin many libraries, and their versions conflict. Installing both in one environment is a
common source of pain. Here dbt lives in its own virtual environment (`/opt/airflow/dbt-venv` in Docker) and is
called by path (`DBT_BIN`). Alternatives: the Cosmos library (renders each dbt model as an Airflow task) or
running dbt in a separate container. The subprocess approach is the simplest that works.

## 17. The dashboard, Docker, tests and CI

### 17.1 Dashboard

`dashboard/app.py` (Streamlit + Plotly) opens `serving.duckdb` **read-only**. All SQL lives in `queries.py`,
which is plain Python functions taking a connection, so it is unit tested without starting Streamlit. Tabs:
Overview, Lines, Stations, Unusual days, Data quality. A banner warns when the data is synthetic.

### 17.2 Docker Compose

* `postgres`: Airflow's own metadata database (run history, not our data).
* `airflow`: `airflow standalone` (scheduler, API server and DAG processor in one container) with the
  LocalExecutor, dbt in its own venv inside the image, `./data` mounted. The UI has no login: fine on your laptop,
  never on a server.
* `dashboard`: Streamlit on port 8501, `./data` mounted **read-only**.
* `demo` (only with `--profile demo`): fills the warehouse with synthetic data.

### 17.3 Tests

* **Unit tests** (pytest) for the API client (with a fake HTTP session: paging, retries, error codes, the sample key),
  the CSV reader (encodings, header mapping, unknown columns), synthetic data (determinism, realism),
  each contract check, landing (atomicity, checksums, idempotency), and the warehouse load (re-load replaces).
* **Integration tests** build the real dbt project on 70 days of synthetic data once per session and check the marts.
* **Dashboard test** uses Streamlit's `AppTest` to run the script and assert no exceptions, 4 metrics, 5 tabs.
* **DAG tests** (`-m airflow`, separate environment) import the DAG and check task order, the retry policy,
  that `max_active_runs` is 1 and that publish updates the serving asset.

### 17.4 CI

GitHub Actions on every push and pull request: lint (ruff) and tests on Python 3.11 and 3.12, DAG tests with
Airflow installed from its official constraints file, and a Docker build of both images. The constraints file pins
every Airflow dependency to versions the Airflow project tested together; installing Airflow without it often breaks.

## 18. Evaluation: how the project was measured

Full results in [EVALUATION.md](EVALUATION.md).

### 18.1 Fault injection

The question "does the pipeline catch bad data?" can only be answered by giving it bad data on purpose.
`evaluation/fault_injection.py` builds 61 clean days, then for each of 12 realistic faults breaks day 62, runs the
normal pipeline, and records which gate fired. A clean day is run as a control.

Result: **12/12 caught**, 9 by the contract in ~0.05 s, the partial publish by a dbt error test, the new line by a
dbt warning, the concert spike by the anomaly mart; **no false alarm** on the clean day. Freshness passes at 3 days
old and errors at 8.

This is the same idea as **mutation testing** in software: you change the input in known ways and check the tests notice.

### 18.2 Benchmark

At 30 days, 1 year and 3 years of history: backfill time per stage, daily incremental run (median of 3), a run with
no new data, a re-run of the same day (with a fingerprint of the fact table before and after, to prove idempotency),
dashboard query times (median of 20), peak memory and disk.

Key numbers: daily run **~5 s** at every size; 3-year backfill **56 s**; full dbt build ~7 s; dashboard queries
2–17 ms; peak memory 245 MB plus 506 MB for dbt. Most of the daily run is dbt's fixed start-up cost.

### 18.3 What was not tested and why

The live API and CSV downloads (the build machine could not reach Seoul's servers), `docker compose up` (no Docker
daemon there; CI builds the images), and real dashboard screenshots (no browser there). Saying clearly what was *not*
tested is part of an honest evaluation.

## 19. Interview questions and answers

**Q1. Walk me through the pipeline.**
Every morning Airflow loads the day Seoul published three days ago. It downloads all pages from the Open API, saves
the raw rows with a checksum, checks them against a data contract, and loads good days into a DuckDB bronze table with
delete-then-insert. dbt then builds staging and a star schema, with an incremental fact table, and runs about 30
tests. If everything passes, the warehouse is copied atomically to a serving file that the Streamlit dashboard reads.

**Q2. How do you make re-runs safe?**
Every write replaces a whole partition instead of appending: the landing folder is swapped with an atomic rename, the
bronze day is deleted and inserted in one transaction, and the fact table uses incremental delete+insert on the day
and station key. The benchmark re-runs a day and checks a fingerprint of the fact table: it is unchanged.

**Q3. What happens if the source sends bad data?**
It depends on the kind. Problems visible in the file itself (schema change, negative counts, duplicates, truncation)
are stopped by the contract before loading; the day goes to quarantine with an audit row, and the Airflow task fails
without retry so someone looks at it. Problems only visible against history (a partial day) fail a dbt test, and the
dashboard keeps the last good copy because publish runs only after tests pass.

**Q4. Why two quality gates?**
They answer different questions. The contract asks whether one file is usable and costs 50 ms. dbt tests ask whether
the model is consistent across days and tables. In the fault-injection test, a day with 85 % of stations passed every
row-level check and was only caught by the dbt test comparing station counts with previous days.

**Q5. What is an incremental model and what can go wrong with it?**
It processes only new or changed data instead of rebuilding the table. Mine rebuilds whole days whose raw rows were
loaded since the last build, so late corrections and removed rows are handled. The risk is logic drift: old rows keep
old logic until you run a full refresh, so any logic change must be followed by `--full-refresh`.

**Q6. Why filter the incremental model on `loaded_at` and not on the date?**
Because Seoul can correct an old day. A corrected day has an old service date but a new load time. Filtering on
`service_date > max(service_date)` would never pick it up.

**Q7. Why DuckDB and not Postgres?**
The workload is analytical (sums over hundreds of thousands of rows), the data is small, and it must run on a laptop
with no server. DuckDB is columnar and in-process, so a full rebuild takes about 7 seconds. Its limit is one writer,
which I handled with `max_active_runs=1` and a separate serving copy. With many concurrent writers or much more data
I would move the same dbt models to Postgres or a cloud warehouse.

**Q8. How does the dashboard read data while the pipeline writes?**
It never reads the warehouse. After a successful build, publish checkpoints the warehouse, copies it to a temp file
and renames it over `serving.duckdb`. The rename is atomic, so readers see the old or the new file, never half of one,
and they never hold a lock on the warehouse. This is the write-audit-publish pattern.

**Q9. How do you handle late data?**
Two ways. The schedule already waits three days, the normal lag. If a day is still not there, the API answers
`INFO-200`, which the client turns into `NoDataYet`, and Airflow retries the extract every hour for six hours. If data
stops for a week, the freshness check fails.

**Q10. How do you backfill three years?**
The fastest way is the portal's CSV files: `load-csv` splits them into days that go through the same contract, then
one dbt build. Through the API, `backfill` loads all days then builds once. Through Airflow, catch-up creates one run
per day, one at a time. Three years took 56 seconds with the CLI.

**Q11. What would you monitor in production?**
Task failures and retries (Airflow alerts), freshness, row counts per day against history, the load audit (rejected
days), dbt test failures and warnings, run duration (a sudden jump often means data growth or a bad query), and the
anomaly list for real-world events.

**Q12. Why not put the logic in the DAG file?**
The scheduler parses DAG files constantly, so they should be light. More importantly, logic in a plain package can be
unit tested, reused by the CLI, and run without Airflow. The DAG only describes order, schedule and retries.

**Q13. Why not retry the contract failure?**
Retries are for problems that heal by themselves: a timeout, a day not yet published. A file with negative counts
will still have them in an hour. Retrying only delays the alert, so the task fails immediately with `AirflowFailException`.

**Q14. Explain your anomaly rule.**
For each station and day type, the baseline is the median traffic over the previous 56 days, excluding the day itself.
A day is flagged at 2× or half the baseline, if the baseline has at least 4 days and 500 people. Median because one
earlier spike would inflate an average; `RANGE` by date so gaps do not stretch the window; same day type so weekends
are compared with weekends.

**Q15. What is the grain of your fact table, and why does it matter?**
One row per station per day. Stating the grain prevents fan-out bugs: if you join a station-day fact to a table at a
finer grain, totals multiply. The `unique_combination` test on `(service_date, station_key)` enforces the grain.

**Q16. What are dbt unit tests, and how are they different from data tests?**
Data tests check the real data in the warehouse. Unit tests run a model on small, fixed input rows and compare to
expected output, so they test the SQL logic itself. Mine prove that `"1,234"` parses, names are trimmed, the newest load
wins, and week-over-week compares to the same weekday.

**Q17. Why keep the raw files when the data is already in the database?**
To rebuild without the API (which can rate-limit, change or lose history), to prove exactly what was received (checksums),
and to debug a rejected day from its exact input.

**Q18. How did you evaluate data quality without real bad data?**
Fault injection: I wrote 12 functions that each break a clean day in a realistic way (duplicates, unit error, truncation,
partial publish, a new line, a spike), ran each through the real pipeline, and recorded which check caught it. All 12
were caught, and a clean control day raised no alarm.

**Q19. Where is the bottleneck, and how would you speed it up?**
For the daily run, dbt's start-up (~4 of ~5 seconds); it does not grow with data. For backfills, the Python contract
checks each row (42 of 56 seconds for 3 years). I could vectorise the contract with DuckDB SQL over the landed file,
or check backfill files in parallel, since days are independent.

**Q20. How would this change at 100× the data?**
Landing to object storage (S3 or GCS) as Parquet instead of JSONL; the warehouse to BigQuery or Snowflake with the same
dbt models; a CeleryExecutor or KubernetesExecutor so runs can go in parallel (the warehouse would allow concurrent
writers); the contract as SQL on the warehouse engine; partitioned and clustered fact tables.

**Q21. What happens when Seoul adds a new subway line?**
The row passes the contract (it is valid data), and the `relationships` test from `dim_station` to the lines seed warns.
The dashboard shows it as `Unknown` in grey until someone adds it to the seed. The pipeline keeps running.

**Q22. What did you get wrong along the way?**
(Answer from your own experience. Examples from this build: the freshness check first failed every backfill run because
old logical dates are stale by definition, so it is now skipped for old runs; dbt's older generic-test syntax raised
deprecation warnings and was moved under `arguments:`; the first terminal demo showed the container's internal
network address, which a public README should not, so the recording now filters it.)

## 20. Glossary

| Term | Meaning |
|---|---|
| Asset (Airflow) | a named piece of data a task produces; other DAGs can be scheduled on it |
| Backfill | loading historical periods, usually after creating a pipeline or fixing a bug |
| Bronze / silver / gold | raw / cleaned / business-ready layers |
| Catch-up | Airflow creating runs for every missed interval since the start date |
| Checkpoint (DuckDB) | writing the write-ahead log into the main database file |
| Data contract | an explicit, checked description of what incoming data must look like |
| DAG | directed acyclic graph: tasks with dependencies and no cycles (both Airflow and dbt build one) |
| Grain | what one row of a table represents |
| Idempotent | doing it twice has the same effect as doing it once |
| Incremental model | a dbt model that processes only new or changed data |
| Lineage | where data came from and what it passed through |
| Logical date | the time slot an Airflow run is for, not when it executes |
| Materialization | how dbt stores a model: view, table, incremental |
| Partition | a slice of data processed as one unit (here, one day) |
| Quarantine | a holding place for rejected data, kept for inspection |
| Seed | a small CSV loaded by dbt as a table |
| Surrogate key | an artificial key (here a hash) instead of a natural multi-column key |
| Write-audit-publish | write to a private place, test it, then expose it atomically |
| XCom | Airflow's mechanism for passing small values between tasks |

## 21. Exercises to go further

1. **Hourly data.** Add the hourly ridership dataset as a second source and model morning and evening peaks.
2. **Parquet landing.** Land Parquet instead of JSONL and compare disk size and load time.
3. **Vectorised contract.** Rewrite the contract as DuckDB SQL over the landed file and measure the backfill speed-up.
4. **Alerting.** Add an `on_failure_callback` that posts to a Slack or email webhook.
5. **Weather join.** Join Korea Meteorological Administration daily weather and test whether rain changes ridership.
6. **dbt docs.** Run `dbt docs generate` and publish the lineage graph with GitHub Pages.
7. **Postgres target.** Add a second dbt target for Postgres and run the same models there.
8. **Anomaly precision.** After a month of real data, label each flagged day as interesting or not and compute precision.
