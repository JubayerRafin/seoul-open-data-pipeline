# Contributing

## Set up

```bash
python -m venv .venv && source .venv/bin/activate      # Python 3.11 or 3.12
make install                                           # pipeline, dbt, dashboard, dev tools
make demo                                              # 6 months of synthetic data
make dashboard                                         # http://localhost:8501
```

Airflow has its own pinned dependencies, so it lives in a second environment:

```bash
python -m venv .venv-airflow && source .venv-airflow/bin/activate
pip install "apache-airflow==3.1.8" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.1.8/constraints-3.12.txt"
pip install -e .
export AIRFLOW_HOME=$PWD/.airflow DBT_BIN=$PWD/.venv/bin/dbt SEOUL_DATA_DIR=$PWD/data
airflow db migrate
pytest -m airflow tests/test_dag.py
```

## Before you open a pull request

```bash
make lint      # ruff check + ruff format --check
make test      # unit, dbt and dashboard tests
```

CI runs the same checks on Python 3.11 and 3.12, the DAG tests with Airflow, and builds both Docker images.

## Rules of the codebase

* **Logic goes in `src/seoul_pipeline/`**, never in the DAG file. The DAG only says order, schedule and retries.
* **Every new data rule gets a test**: a contract check in `contracts.py` with a pytest case, or a dbt test in the model's YAML.
* **Every new failure mode gets a fault** in `faults.py`, so the evaluation proves it is caught.
* **Typing happens in staging only.** Bronze stays text.
* **Loads must stay idempotent.** Re-running a day must give the same tables.
* **Dashboard SQL lives in `queries.py`**, with a test.
* Run `python evaluation/fault_injection.py` after changing the contract or tests, and
  `python evaluation/benchmark.py` after changing models, and update `docs/EVALUATION.md` if the numbers move.

## Commit messages

Short imperative subject (`Add freshness check to the DAG`), a body that says why when it is not obvious.
