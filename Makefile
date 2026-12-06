.PHONY: install lint format typecheck test check benchmark extract load up down db-up db-down airflow-logs dbt-install dbt-debug dbt-parse dbt-build dbt-docs clean

UV := uv
DBT := .dbt_venv/bin/dbt
DBT_FLAGS := --project-dir dbt --profiles-dir dbt

install:
	$(UV) sync --locked

lint:
	$(UV) run ruff check .

format:
	$(UV) run ruff format .

typecheck:
	$(UV) run mypy src

test:
	$(UV) run pytest

check: lint typecheck test

benchmark:
	$(UV) run python explorations/polars_vs_pandas_benchmark.py --repeats 3

extract:
	$(UV) run nyc-civic-pulse --date $(DATE)

load:
	$(UV) run nyc-civic-pulse --date $(DATE) --load-only

up:
	mkdir -p dags logs data/staging
	docker compose up -d --build

down:
	docker compose down

db-up:
	docker compose up -d warehouse-db adminer

db-down:
	docker compose down

airflow-logs:
	docker compose logs -f airflow-scheduler airflow-api-server airflow-dag-processor

dbt-install:
	$(UV) venv .dbt_venv --python 3.12 --allow-existing
	$(UV) pip install --python .dbt_venv/bin/python -r dbt/requirements.txt

dbt-debug:
	bash -c 'set -a && [ -f .env ] && source .env; set +a && $(DBT) debug $(DBT_FLAGS)'

dbt-parse:
	bash -c 'set -a && [ -f .env ] && source .env; set +a && $(DBT) parse $(DBT_FLAGS)'

dbt-build:
	bash -c 'set -a && [ -f .env ] && source .env; set +a && $(DBT) build $(DBT_FLAGS)'

dbt-docs:
	bash -c 'set -a && [ -f .env ] && source .env; set +a && $(DBT) docs generate $(DBT_FLAGS)'

clean:
	rm -rf .pytest_cache .mypy_cache .ruff_cache dist build dbt/target dbt/logs
