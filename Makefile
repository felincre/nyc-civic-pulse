.PHONY: install lint format typecheck test check extract clean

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

clean:
	rm -rf .pytest_cache .mypy_cache .ruff_cache dist build
