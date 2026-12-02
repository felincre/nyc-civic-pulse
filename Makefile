.PHONY: install lint format typecheck test check extract load db-up db-down clean

UV := uv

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

extract:
	$(UV) run nyc-civic-pulse --date $(DATE)

load:
	$(UV) run nyc-civic-pulse --date $(DATE) --load-only

db-up:
	docker compose up -d warehouse-db adminer

db-down:
	docker compose down

clean:
	rm -rf .pytest_cache .mypy_cache .ruff_cache dist build
