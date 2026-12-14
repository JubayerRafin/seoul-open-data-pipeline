# Runbook

What to do when the pipeline needs a person. Commands use the CLI (`seoul-pipeline`); in
Docker, prefix them with `docker compose exec airflow`.

## Daily operation

Nothing to do. At 07:00 Seoul time the DAG `seoul_subway_daily` loads the service day three
days earlier, builds the models, runs every test and publishes the dashboard copy.

Healthy signs:
* the Airflow run is green (`check_freshness` may be skipped on catch-up runs, which is normal);
* the dashboard header shows data up to three days ago;
* the **Data quality** tab shows the last load as `loaded` and no failing checks.

## Alert: `extract_and_land` is retrying

**Cause:** Seoul has not published the day yet (`INFO-200`), or the API is slow or down.

**Action:** usually none: the task retries every hour for six hours. If it still fails:
1. Check the dataset page on data.seoul.go.kr for a notice.
2. Test the key: `seoul-pipeline smoke-api --date <the day>`.
   `INFO-100` or a message about the key means the key is wrong or expired.
3. Clear the task in Airflow once the source is back; nothing else is needed.

## Alert: `validate_and_load` failed (contract violation)

**Cause:** the day broke the raw data contract. It was **not** loaded; the dashboard still shows
the previous good data.

1. Read the reason in the task log (or `ops.load_audit`, the Data quality tab): it names each failing check and how many rows broke it.
2. Look at the file: `data/quarantine/use_date=YYYY-MM-DD/rows.jsonl` and `_manifest.json`.
3. Decide:
   * **Upstream error that Seoul will fix** (truncated, duplicated, wrong date): wait, then clear
     `extract_and_land` for that run, which downloads the day again.
   * **Real change in the source** (a renamed column, a new format): change the source reader or
     contract in code, add a test with the new shape, release, then re-run the day.
   * **A legitimate edge case the contract is too strict about**: adjust the threshold in
     `contracts.py` or the environment (`SEOUL_MIN_ROWS_PER_DAY`), with a test.
4. Never edit a quarantined file by hand to make it pass. The landing zone must stay what the
   source sent.

## Alert: `dbt_build` failed

**Cause:** an `error` test failed on the modelled data, or a model has a bug.

1. The Data quality tab lists the failing tests (from `ops.dbt_results`); the task log has dbt's output.
2. See the failing rows:
   ```bash
   SEOUL_WAREHOUSE_PATH=data/warehouse.duckdb dbt test --project-dir dbt --profiles-dir dbt \
       --select <test_name> --store-failures
   ```
   then query the `*_dbt_test__audit` schema in `data/warehouse.duckdb`.
3. Common case, `assert_station_count_not_dropping`: Seoul published a partial day.
   Wait for the full publish, then re-run the day (it replaces the partial one).
4. The serving copy was not replaced, so users still see the last good data.

## Alert: `check_freshness` failed

The newest service day is more than 7 days old. Look at the last week of runs: something
upstream has been failing quietly, or the DAG was paused. Fix the cause, then let catch-up runs
load the missing days.

## Re-run one day

Airflow: clear the run for that logical date (logical date = service day + 3). Or:

```bash
seoul-pipeline run-day --date 2025-11-03 --source api
```

Re-running is safe: the day is replaced in the landing zone, in bronze (delete+insert in one
transaction) and in the fact table (incremental delete+insert).

## Backfill history

Fast path, from the portal's CSV files (one file per month or year):

```bash
seoul-pipeline load-csv ~/Downloads/CARD_SUBWAY_MONTH_202501.csv ~/Downloads/CARD_SUBWAY_MONTH_202502.csv
seoul-pipeline build && seoul-pipeline publish
```

From the API, one call per day, built once at the end:

```bash
seoul-pipeline backfill --start 2025-01-01 --end 2025-11-30 --source api
```

Through Airflow: set `PIPELINE_START_DATE` and `PIPELINE_CATCHUP=true`; runs go one at a time
(`max_active_runs=1`).

## Rebuild everything

From the landing zone, without calling the API:

```bash
rm data/warehouse.duckdb
seoul-pipeline replay                 # bronze from landed files (checksums verified)
seoul-pipeline build --full-refresh   # every model from scratch
seoul-pipeline publish
```

Use `build --full-refresh` alone after changing the logic of `fct_station_daily`.

## A new subway line appears

The `relationships` test on `dim_station.line_name` warns. Add the line to
`dbt/seeds/subway_lines.csv` (Korean name, English name, group, colour), then
`seoul-pipeline build`. Until then it shows as group `Unknown` in grey.

## Yearly: public holidays

`dbt/seeds/kr_public_holidays.csv` covers 2015–2030. To extend or refresh it after the government
adds a temporary holiday: `make seed`, then `seoul-pipeline build --full-refresh`.

## Where things are

| What | Where |
|---|---|
| Raw files | `data/landing/subway_ridership/use_date=…/` |
| Rejected days | `data/quarantine/` |
| Warehouse (write) | `data/warehouse.duckdb` |
| Dashboard copy (read) | `data/serving.duckdb` |
| Load history | `ops.load_audit` |
| dbt test history | `ops.dbt_results` |
| dbt artefacts | `dbt/target/` (`run_results.json`, `manifest.json`) |
