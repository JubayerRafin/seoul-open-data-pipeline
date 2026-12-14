# High-Level Design (HLD)

## 1. Purpose

Load Seoul's daily subway ridership (taps on and off per line and station) every day,
check it, model it into analytics tables, and serve it to a dashboard, in a way that is
repeatable, testable and safe to re-run. The project is a portfolio piece for a
data-engineering role, so every design choice is one a production team would recognise.

**In scope:** daily incremental loads, historical backfills from CSV, two data-quality
gates, a dimensional model, anomaly detection, a dashboard, Docker, CI, measured evaluation.

**Out of scope:** streaming, multi-tenant access control, cloud deployment, hourly data.

## 2. Context

```mermaid
flowchart LR
    API["Seoul Open API<br>CardSubwayStatsNew<br>(daily, 3-day lag)"] --> P
    CSV["Monthly / yearly CSV<br>from data.seoul.go.kr"] --> P
    SYN["Synthetic generator<br>(same schema, offline)"] --> P
    P["seoul-open-data-pipeline<br>(Airflow + Python + dbt + DuckDB)"] --> D["Streamlit dashboard"]
    P --> A["Airflow UI<br>(runs, retries, logs)"]
    U(("Analyst / reviewer")) --> D
    O(("Operator")) --> A
```

## 3. Layers

```mermaid
flowchart LR
    subgraph Extract
      E1[API client<br>paged, retried] --> L
      E2[CSV reader<br>UTF-8 / CP949] --> L
    end
    L["Landing zone<br>data/landing/subway_ridership/use_date=…/<br>rows.jsonl + _manifest.json<br>(immutable, checksummed)"] --> C{"Gate 1:<br>raw data contract"}
    C -- fail --> Q["data/quarantine/<br>+ ops.load_audit"]
    C -- pass --> B["Bronze<br>raw.card_subway_stats<br>(all text + lineage columns)"]
    B --> S["dbt staging<br>stg_card_subway_stats (view)"]
    S --> M["dbt marts<br>dims, fact (incremental), summaries, anomalies"]
    M --> T{"Gate 2:<br>dbt tests"}
    T -- error --> F["run fails,<br>serving copy unchanged"]
    T -- pass --> V["serving.duckdb<br>(atomic copy)"]
    V --> DB[Dashboard]
```

| Layer | Where | Written by | Purpose |
|---|---|---|---|
| Landing | `data/landing/subway_ridership/use_date=…/` | extract | Exact copy of what the source sent, so any day can be replayed without calling the API again |
| Quarantine | `data/quarantine/` | contract | Bad partitions kept for a person to look at, never loaded |
| Bronze | `raw.card_subway_stats` | loader | Source columns as text plus `_partition_date`, `_source`, `_load_id`, `_loaded_at` |
| Ops | `ops.load_audit`, `ops.dbt_results` | loader, dbt runner | Every load attempt and every dbt node result, shown on the dashboard |
| Staging | `staging.stg_card_subway_stats` | dbt (view) | Typed, trimmed, English names, de-duplicated |
| Reference | `reference.kr_public_holidays`, `reference.subway_lines` | dbt seeds | Holidays 2015–2030; line names, groups and colours |
| Marts | `marts.*` | dbt (tables) | `dim_date`, `dim_station`, `fct_station_daily`, `mart_daily_summary`, `mart_line_daily`, `mart_station_profile`, `mart_station_anomalies` |
| Serving | `data/serving.duckdb` | publish | Read-only copy for the dashboard |

## 4. Key design decisions

| Decision | Why | Trade-off |
|---|---|---|
| **ELT with an immutable landing zone** | The source can change or disappear; landed files let us rebuild everything (`replay`) and prove what we received (sha256 in the manifest) | Disk: ~34 MB per year of landing files |
| **Contract before load** | A bad day must never reach the warehouse. Checking in Python before the load is cheap (~0.05 s) and blocks the run with a clear message | Two places hold rules (contract and dbt tests); each has a clear job: *is this file usable?* vs *is the model right?* |
| **Bronze keeps everything as text** | Loading never fails on a type surprise; typing happens in one place (staging) where it is tested | Slightly larger bronze table |
| **Partition overwrite (delete+insert per day) in one transaction** | Re-running a day gives the same result (idempotent); no duplicates after retries | — |
| **Incremental fact table keyed by `loaded_at`** | A daily run rebuilds only the days whose raw rows changed, including an old day that was re-loaded | A logic change needs `--full-refresh` |
| **DuckDB + publish-by-copy** | DuckDB allows one writer. The pipeline writes `warehouse.duckdb`; after tests pass it is copied to a temp file and swapped in with `os.replace`, which is atomic, so the dashboard never sees a half-built model and never blocks the loader | One extra copy of the database on disk (12 MB per year) |
| **dbt in its own virtual env, called as a subprocess** | Airflow and dbt pin conflicting libraries; separating them is what the dbt and Airflow docs both recommend | Slight start-up cost per run (~4 s, most of a daily run) |
| **One Airflow run per service day, `max_active_runs=1`** | Backfill = Airflow catch-up; runs never compete for the DuckDB lock | Backfilling years through Airflow is slow, so the CLI also has a bulk `backfill` and `load-csv` |
| **Retry only what can heal** | Extract retries hourly for 6 hours (day not published yet); a contract failure does not retry (bad data does not fix itself) | — |
| **Synthetic source with the real schema** | CI, tests and the demo run without a key or network | Synthetic numbers must be labelled everywhere; they are |

## 5. Quality attributes

| Attribute | How it is met | Evidence |
|---|---|---|
| Correctness | Contract + 29 dbt data tests + 2 dbt unit tests + 60 pytest tests | [EVALUATION.md](EVALUATION.md) §2 |
| Detects bad data | 12 injected faults, each must be caught by a named check | 12/12 caught, no false alarm on a clean day |
| Idempotent | Partition overwrite + incremental delete+insert | Re-running a day leaves the fact table unchanged (same hash fingerprint before and after) |
| Fast on a laptop CPU | DuckDB columnar engine, incremental models | 3 years of history build in 56 s; a daily run takes ~5 s |
| Observable | `ops.load_audit`, `ops.dbt_results`, Airflow logs, dashboard Data quality tab | Dashboard tab and Airflow run log |
| Recoverable | Landing zone replay, quarantine, `--full-refresh` | [RUNBOOK.md](RUNBOOK.md) |
| Portable | Docker Compose; CI on Python 3.11 and 3.12 | `.github/workflows/ci.yml` |

## 6. Failure modes and what happens

| What goes wrong | Where it is caught | Result |
|---|---|---|
| Day not published yet (`INFO-200`) | extract | Airflow retries hourly up to 6 times |
| API 429 / 5xx / timeout | API client | Exponential back-off, then Airflow retry |
| Schema change, nulls, negative or text counts, duplicates, wrong date, truncated page | Gate 1 (contract) | Partition quarantined, audit row written, run fails without retry |
| A day that is valid row by row but is missing stations | Gate 2 (`assert_station_count_not_dropping`) | Run fails, serving copy keeps the previous good version |
| A new line name not in the reference seed | Gate 2 (relationships test, warn) | Run passes, warning visible on the dashboard |
| A real but unusual day (concert, disruption) | `mart_station_anomalies` | Listed on the "Unusual days" tab |
| Source stops updating | dbt source freshness (warn after 4 days, error after 7) | `check_freshness` task fails |

## 7. Evaluation plan (summary)

1. **Data quality:** inject 12 kinds of realistic faults into one day and record which gate catches each, how fast, and whether a clean day raises a false alarm.
2. **Speed and resources:** backfill 30 days, 1 year and 3 years; time each stage, a daily incremental run, a no-op run and a re-run; record peak memory and disk.
3. **Orchestration:** run the real DAG with `airflow dags test` and time every task.
4. **Serving:** time every dashboard query on 3 years of data.

Results: [EVALUATION.md](EVALUATION.md). Details of tables, checks and code: [LLD.md](LLD.md).
