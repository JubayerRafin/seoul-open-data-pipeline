# Common commands. Without Docker: make install, then make demo and make dashboard.
PY ?= python

.PHONY: install lint test test-all demo dashboard build up down clean seed

install:
	$(PY) -m pip install -r requirements-dev.txt -e .

lint:
	ruff check . && ruff format --check .

test:                       ## unit + dbt + dashboard tests (no Airflow, no network)
	$(PY) -m pytest --cov=seoul_pipeline --cov-report=term-missing

demo:                       ## 6 months of synthetic data, built and published
	seoul-pipeline backfill --start 2025-06-01 --end 2025-11-30 --source synthetic

dashboard:
	streamlit run dashboard/app.py

build:
	seoul-pipeline build && seoul-pipeline publish

seed:                       ## regenerate the Korean public holiday seed
	$(PY) scripts/generate_holiday_seed.py

up:
	docker compose up -d --build

down:
	docker compose down

clean:
	rm -rf data dbt/target dbt/logs
