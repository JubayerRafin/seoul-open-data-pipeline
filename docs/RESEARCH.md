# Research: choosing the dataset and the stack

This document records how the dataset and the tools were chosen, before any code
was written, and why. It ends with the decisions and what they cost.

## 1. Requirements

| # | Requirement | What it rules in or out |
|---|-------------|-------------------------|
| R1 | Real, public Seoul data that updates on its own | Needs a daily or monthly feed, not a one-off file |
| R2 | Free to use, no paid account; anything that needs a sign-up stays optional | The whole project must run without a key (for CI and for anyone cloning it) |
| R3 | Shows data engineering, not modelling: scheduling, incremental loads, data tests, lineage | Needs orchestration plus a transformation layer with tests |
| R4 | Runs on a normal laptop CPU, one `docker compose up` | Rules out Spark clusters, cloud warehouses, GPU anything |
| R5 | Tools a Korean data team uses, so the project reads as familiar in an interview | Airflow and dbt are the common pair in job posts |
| R6 | Measurable: data quality and speed must produce numbers | Every check must report pass/fail counts; every stage must be timed |

## 2. Dataset candidates (data.seoul.go.kr)

| Dataset | Update | Size | Access | Verdict |
|---|---|---|---|---|
| **Subway ridership per line and station per day** (OA-12914, OpenAPI `CardSubwayStatsNew`) | Daily, about 3 days late | ~600 rows/day, ~220k rows/year | OpenAPI with a free key; monthly/yearly CSV download; no restriction on use | **Chosen** |
| Subway ridership per station per hour (monthly) | Monthly | ~600 stations × 24 hours | OpenAPI / CSV | Good second source later; monthly cadence is less interesting to schedule |
| Ttareungyi (public bike) rentals | Monthly files | Millions of rows | CSV | Bigger, but monthly files, so no daily pipeline story |
| Apartment sale prices (MOLIT) | Daily | Small | data.go.kr key, XML | Housing is interesting, but the API needs a data.go.kr key and returns XML per district and month: more plumbing, less to model |

Why subway ridership wins:
* **A real daily feed with a known lag.** A daily schedule, late-arriving data, and
  backfills are the core problems of batch data engineering; this dataset has all three.
* **Two access paths.** The OpenAPI suits daily incremental loads; the CSV files suit
  backfilling years of history in one go. The pipeline uses both.
* **Clear quality rules.** Counts must be whole and non-negative, one row per line
  and station per day, about 600 stations every day, boardings roughly equal to
  alightings network-wide. Those become tests.
* **Questions people care about.** Busiest stations, commuter versus leisure stations,
  holiday effects (Seollal, Chuseok), unusual days (festivals, concerts, disruptions).

### What the API looks like

```
http://openapi.seoul.go.kr:8088/{KEY}/json/CardSubwayStatsNew/{start}/{end}/{YYYYMMDD}
→ {"CardSubwayStatsNew": {"list_total_count": 6xx, "RESULT": {"CODE": "INFO-000"}, "row": [
     {"USE_YMD": "20251103", "SBWY_ROUT_LN_NM": "2호선", "SBWY_STNS_NM": "강남",
      "GTON_TNOPE": ..., "GTOFF_TNOPE": ..., "REG_YMDT": ...}, ...]}}
```

* At most 1,000 rows per request, so the client pages using `list_total_count`.
* `INFO-200` means "no data for that date": usually just not published yet, so it is retried, not failed.
* The key `sample` works without signing up but returns only rows 1–5: enough for a smoke test.

Source: [dataset page OA-12914](https://data.seoul.go.kr/dataList/OA-12914/S/1/datasetView.do)
(daily update, 3-day lag, CSV files from 2015, "이용허락범위 제한 없음"; request format and
output fields on its Open API tab).

## 3. Stack candidates

### Orchestration

| Option | For | Against |
|---|---|---|
| **Apache Airflow 3** | Very common in Korean data-engineering job posts; retries, backfill (`catchup`), UI, assets | Heavier to run locally |
| Dagster | Asset-first, great local UX | Less common in Korean job posts |
| Prefect | Simple Python API | Same |
| cron + scripts | Zero setup | No retries, no backfill, no history: exactly what a pipeline project should show it can do better |

**Chosen: Airflow 3**, run as `airflow standalone` with Postgres in Docker Compose (about 2 GB RAM).

### Transformation and testing

| Option | For | Against |
|---|---|---|
| **dbt Core** | SQL models with dependencies, incremental models, generic and singular data tests, unit tests, docs and lineage; the default "T" in ELT | One more tool to learn |
| Pandas scripts | Familiar | No lineage, tests are ad hoc, does not scale as a team practice |
| Spark | Scales | Pointless for 220k rows/year; needs a JVM and memory |

**Chosen: dbt Core with the dbt-duckdb adapter.**

### Warehouse

| Option | For | Against |
|---|---|---|
| **DuckDB** | In-process, a single file, columnar and fast on a laptop; dbt adapter is mature; zero ops | One writer at a time, so readers and the loader must be separated |
| PostgreSQL | Familiar, many concurrent users | Row store; analytics on millions of rows slower; another server to run |
| BigQuery / Snowflake | What companies use at scale | Needs a cloud account and a card; violates R2/R4 |

**Chosen: DuckDB.** The single-writer limit is handled by design: Airflow runs one
DAG run at a time (`max_active_runs=1`), and the dashboard reads a *copy* that is
published atomically after each successful build (see HLD §4). The SQL is standard
enough that moving the marts to Postgres or BigQuery is a profile change plus small edits.

### Data quality

Two gates instead of one big tool:

1. **Raw data contract in Python** (before anything is written to the warehouse): schema,
   types, ranges, uniqueness, row counts against what the API itself reports. A broken
   day is quarantined and never loaded.
2. **dbt tests** on the models: uniqueness, not-null, relationships, ranges, plus
   singular tests for partial days and gaps, unit tests for tricky SQL, and source
   freshness.

Great Expectations / Soda were considered. They add a third configuration language for
checks that dbt tests and 100 lines of Python already cover, so they were left out.

### Dashboard

| Option | For | Against |
|---|---|---|
| **Streamlit** | Pure Python, the queries can be unit tested, deploys anywhere | Less polished than BI tools |
| Metabase / Superset | Real BI tools | Another server, configuration lives in its database, harder to version and test |

**Chosen: Streamlit + Plotly**, reading only the published DuckDB file.

## 4. Decisions

* **Data:** Seoul daily subway ridership per line and station (OA-12914), API for daily
  loads, CSV for backfills.
* **Layers:** landing (raw files) → bronze (`raw.card_subway_stats`) → dbt staging → marts → serving copy.
* **Stack:** Airflow 3 · dbt Core + dbt-duckdb · DuckDB · Streamlit · Docker Compose · GitHub Actions.
* **Quality:** raw contract with quarantine, dbt tests (error and warn levels), anomaly mart, freshness.
* **Offline mode:** a deterministic synthetic generator with the exact API schema, so CI,
  tests and the demo run with no key and no network.

## 5. Known limits of the choice

* The real API needs a free key from data.seoul.go.kr. Without one, the pipeline runs on
  synthetic data or on CSV files you download yourself.
* Daily totals are per line *section* as Seoul reports them (a transfer counts on the
  line where the card was tapped), so "line totals" are tap counts, not unique riders.
* DuckDB is the right size for this data; a multi-team warehouse would use Postgres,
  BigQuery or Snowflake with the same dbt models.
