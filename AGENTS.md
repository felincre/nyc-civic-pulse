# Engineering Guidelines — nyc-civic-pulse

## Stack & Versions
- **Language:** Python 3.12 managed with `uv` (`pyproject.toml` + `uv.lock`).
- **Processing:** `pandas` (PyArrow backend) for staging normalization and Parquet output.
- **Warehouse:** PostgreSQL 16 (local Docker) / Amazon Redshift (cloud target), decoupled via environment variables.
- **Transformation:** `dbt-core` (`staging` views -> `snapshots` SCD2 -> `marts` Star Schema & incremental facts).
- **Orchestration:** Apache Airflow 3 (`airflow.sdk`, `CronDataIntervalTimetable`).

## Mandatory Engineering Rules
1. **Incremental & Idempotent:** Pipelines must always operate on `[data_interval_start, data_interval_end)` — never `date.today()`. Loads must be idempotent (`DELETE` partition + `INSERT` in a single transaction).
2. **Code Quality:** All functions in `src/` require PEP 484 type annotations and PEP 257 docstrings. Run `make lint`, `make typecheck`, and `make test` before committing.
3. **Security:** Never commit `.env`, API tokens, or database credentials. Only `.env.example` is tracked in Git.
4. **Stacked PRs & Small Commits:** Never commit feature work directly to `main`. Organize Tasks into native Sub-issues, build dependent changes as stacked branches (`gh stack`), use Conventional Commits (`feat:`, `fix:`, `test:`, `docs:`, `chore:`), and require green CI before merging.
5. **Iterative SDD:** Specify each increment/layer before writing code and keep diffs focused on a single layer.
