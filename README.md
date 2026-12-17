# NYC Civic Pulse

**NYC Civic Pulse** is an end-to-end, containerized **ELT Data Application** that correlates daily **New York City 311 civic service requests** with **hourly borough weather telemetry** and **operational municipal agency SLA targets** to measure how urban weather conditions impact civic demand and agency response times.

> **Walkthrough Video:** [NYC Civic Pulse — End-to-End Architecture & Live Demo](https://youtu.be/g_AnczjvP0E)

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Sources["1. Data Sources (Temporal APIs + OLTP)"]
        S1["NYC Open Data 311 API\n(SODA REST, ~8k-13k rows/day)"]
        S2["Open-Meteo Archive API\n(Hourly weather, 5 boroughs)"]
        S3[("PostgreSQL 16 (OLTP)\nops.agency_sla_targets")]
    end

    subgraph Orchestration["2. Orchestration & Ingestion (Docker Compose)"]
        AF["Apache Airflow 3.0.1\n(airflow.sdk + CronDataIntervalTimetable)"]
        PY["Python 3.12 + pandas\n(@retry_with_backoff)"]
        PQ["Parquet Staging\ndata/staging/<source>/dt=YYYY-MM-DD/"]
        AF --> PY --> PQ
    end

    subgraph Warehouse["3. Analytical Data Warehouse (OLAP: Amazon Redshift / PostgreSQL)"]
        RAW[("Raw Layer\nnyc_311_requests\nnyc_hourly_weather\nagency_sla_targets")]
        STG["dbt Staging (Views)\nstg_nyc_311_requests\nstg_nyc_hourly_weather\nstg_agency_sla_targets"]
        SNAP["dbt Snapshot (SCD Type 2)\nsnap_service_request_status"]
        MARTS["dbt Marts (Star Schema + Data Mart)\ndim_agency · dim_borough · dim_complaint_type · dim_date\ndim_service_request_status (SCD2 view)\nfct_service_requests (incremental) · fct_hourly_weather\nagg_daily_civic_weather_impact"]
        RAW --> STG --> SNAP --> MARTS
        STG --> MARTS
    end

    S1 --> PY
    S2 --> PY
    S3 --> PY
    PQ -->|"Idempotent DELETE + INSERT"| RAW
    AF -->|"/opt/dbt_venv/bin/dbt build"| STG
```

### Dimensional Model (Star Schema)

```mermaid
erDiagram
    fct_service_requests }o--|| dim_agency : "agency_key"
    fct_service_requests }o--|| dim_borough : "borough_key"
    fct_service_requests }o--|| dim_complaint_type : "complaint_type_key"
    fct_service_requests }o--|| dim_date : "date_key"
    fct_hourly_weather }o--|| dim_borough : "borough_key"
    fct_hourly_weather }o--|| dim_date : "date_key"

    fct_service_requests {
        varchar unique_key PK
        varchar agency_key FK
        varchar borough_key FK
        varchar complaint_type_key FK
        int date_key FK
        timestamptz created_at
        timestamptz closed_at
        numeric resolution_hours
        boolean is_closed
        boolean is_sla_met
        boolean is_sla_within_24h
        date partition_date
    }

    fct_hourly_weather {
        varchar weather_observation_key PK
        varchar borough_key FK
        int date_key FK
        timestamptz observed_at
        double temperature_c
        double precipitation_mm
        double wind_speed_kmh
        varchar weather_severity
    }

    dim_agency {
        varchar agency_key PK
        varchar agency
        varchar agency_name
        varchar department_group
        double target_sla_hours
        varchar priority_tier
    }

    dim_borough {
        varchar borough_key PK
        varchar borough
    }

    dim_complaint_type {
        varchar complaint_type_key PK
        varchar complaint_type
        varchar descriptor
    }

    dim_date {
        int date_key PK
        date date_day
        int year
        int month
        int day_of_week
        boolean is_weekend
    }

    dim_service_request_status {
        varchar status_history_key PK
        varchar unique_key
        varchar status
        timestamptz valid_from
        timestamptz valid_to
        boolean is_current
    }
```

---

## Data Sources

| Source | Type | Granularity & Volume | Historical Depth | Authentication |
| :--- | :--- | :--- | :--- | :--- |
| **NYC Open Data 311 (`erm2-nwe9`)** | Public REST API (SODA) | Second-level timestamps; **~8,000–13,000 rows/day** (created or updated within `[data_interval_start, data_interval_end)`). | 2020 to ~48h lag (updated daily). | Open (optional free `NYC_APP_TOKEN` in `.env` for higher rate limits). |
| **Open-Meteo Archive API** | Public REST API | Hourly telemetry across all 5 NYC boroughs (**120 rows/day**). | 1940 to recent days. | Open (no API key required). |
| **Auxiliary PostgreSQL OLTP** | Local SQL DB (`ops.agency_sla_targets`) | Operational reference catalog of municipal agency SLA targets and priority tiers. | Continuously versioned via pipeline snapshots. | Local Docker Compose credentials via `.env`. |

---

## Repository Structure

```text
nyc-civic-pulse/
├── .github/workflows/ci.yml              # CI: ruff (incl. PEP 257), mypy, pytest-cov >= 80%, uv build, dbt parse, Gitleaks
├── dags/
│   └── nyc_civic_daily_elt.py            # Airflow 3 DAG (airflow.sdk, CronDataIntervalTimetable, Variables, BashOperator)
├── dbt/
│   ├── dbt_project.yml                   # Layered materializations (staging views, snapshots SCD2, marts tables/incremental)
│   ├── profiles.yml                      # 100% env_var() dual-target profile: `dev` (Postgres) & `redshift` (Amazon Redshift)
│   ├── requirements.txt                  # Isolated dbt-core, dbt-postgres, dbt-redshift dependencies
│   ├── macros/
│   │   ├── diff_hours.sql                # Portable timestamp diff (`datediff` on Redshift, `extract(epoch)` on Postgres)
│   │   ├── generate_schema_name.sql      # Multi-schema in Postgres (`staging`/`marts`), single assigned schema in Redshift
│   │   └── surrogate_key.sql             # Portable deterministic MD5 surrogate keys
│   ├── models/
│   │   ├── staging/                      # `_sources.yml`, `stg_nyc_311_requests`, `stg_nyc_hourly_weather`, `stg_agency_sla_targets`
│   │   └── marts/                        # `dim_*`, incremental `fct_*`, `agg_daily_civic_weather_impact`, `_marts_models.yml`
│   ├── snapshots/
│   │   └── snap_service_request_status.sql  # SCD Type 2 lifecycle tracking (`dbt_valid_from`, `dbt_valid_to`)
│   └── tests/
│       └── assert_non_negative_resolution_hours.sql  # Singular business-rule test
├── docker/
│   ├── airflow/Dockerfile                # Custom apache/airflow:3.0.1-python3.12 + package + isolated /opt/dbt_venv
│   └── postgres/init_oltp.sql            # Auto-seeds `ops.agency_sla_targets` on Postgres startup
├── src/nyc_civic_pulse/
│   ├── config.py                         # Immutable Settings, WarehouseSettings, and OltpSettings from environment variables
│   ├── decorators.py                     # `@retry_with_backoff` exponential backoff decorator for transient HTTP failures
│   ├── extract.py                        # Paginated NYC 311 and multi-borough Open-Meteo incremental extractors
│   ├── oltp.py                           # Auxiliary PostgreSQL OLTP bootstrap check and SLA catalog extractor
│   ├── transform.py                      # Vectorized pandas cleaning, deduplication, and Parquet staging writer
│   ├── transform_polars.py               # Optional Polars engine with strict row/schema parity (`--engine polars`)
│   ├── load.py                           # Atomic DELETE+INSERT loader (SQLAlchemy for Postgres, psycopg2 execute_values for Redshift)
│   └── cli.py                            # CLI entrypoint (`nyc-civic-pulse --date YYYY-MM-DD [--engine pandas|polars] [--load]`)
├── explorations/                         # Polars vs. pandas benchmark suite, executed Jupyter notebook, and compatibility analysis
├── tests/                                # Offline pytest suite (28 tests, ~96% coverage, including cross-engine parity)
├── docker-compose.yml                    # Full stack: Airflow 3, Postgres OLTP/DW, Adminer (healthchecks + memory limits)
├── Makefile                              # Reproducible developer shortcuts (`make up`, `make check`, `make dbt-build`, etc.)
├── pyproject.toml                        # uv dependencies, ruff, mypy --strict, pytest-cov >= 80%
├── uv.lock                               # Deterministic dependency lockfile
└── .env.example                          # Environment variable template (no real credentials)
```

---

## Quickstart (Step by Step)

### Prerequisites
- **Docker** and **Docker Compose v2** (4+ GB RAM recommended for the full Airflow 3 stack)
- **Python 3.12+** and **[`uv`](https://docs.astral.sh/uv/)** (for local CLI runs and tests)
- **GNU Make** (optional; all commands can also be run directly)

### 1. Clone and Configure Environment Variables
```bash
git clone https://github.com/felincre/nyc-civic-pulse.git
cd nyc-civic-pulse
cp .env.example .env
```

Generate local Airflow secrets (never commit `.env`):
```bash
python3 -c "import base64, os, secrets; print('AIRFLOW__CORE__FERNET_KEY=' + base64.urlsafe_b64encode(os.urandom(32)).decode()); print('AIRFLOW__API_AUTH__JWT_SECRET=' + secrets.token_hex(32))"
```
Paste those two values into your `.env` file.

<details>
<summary>Environment Variable Reference (<code>.env.example</code>)</summary>

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `STAGING_DIR` | `./data/staging` | Local Parquet staging directory (mounted into Airflow at `/opt/airflow/data/staging`). |
| `NYC_APP_TOKEN` | _(empty)_ | Optional free NYC Open Data SODA token to avoid anonymous rate throttling. |
| `NYC_PAGE_LIMIT` | `5000` | Page size for NYC 311 pagination (also exposed as Airflow Variable `nyc_page_limit`). |
| `WAREHOUSE_TYPE` | `postgres` | Analytical warehouse backend: `postgres` (local) or `redshift` (Amazon Redshift). |
| `WAREHOUSE_HOST` / `PORT` / `DB` / `USER` / `PASSWORD` | local Postgres | Analytical warehouse credentials (never committed). |
| `WAREHOUSE_RAW_SCHEMA` / `WAREHOUSE_SCHEMA` | `raw` / `public` | Target schemas (set both to your assigned schema on shared Redshift clusters). |
| `OLTP_HOST` / `PORT` / `DB` / `USER` / `PASSWORD` | local Postgres | Auxiliary operational PostgreSQL database serving `ops.agency_sla_targets`. |
| `DBT_TARGET` | `dev` | Active dbt profile target: `dev` (Postgres) or `redshift` (also Airflow Variable `dbt_target`). |
| `AIRFLOW_UID` | `1000` | Host UID on Linux to preserve file ownership on bind-mounted volumes. |

</details>

### 2. Start the Full Stack with Docker Compose
```bash
make up
# Equivalent to: mkdir -p dags logs data/staging && docker compose up -d --build
```

Verify all services are healthy:
```bash
docker compose ps
```
- **Apache Airflow 3 UI:** `http://localhost:8080`
- **Adminer (PostgreSQL SQL UI):** `http://localhost:8081` (`System: PostgreSQL`, `Server: warehouse-db`, `Database: civic_dw`)

### 3. Execute the Incremental ELT DAG and Verify Idempotency
Run the full DAG end-to-end for a specific logical date via Airflow 3 CLI (or trigger it from the UI):
```bash
# Run 1: parallel extraction (NYC 311, Open-Meteo, OLTP SLAs) -> Parquet -> raw -> dbt build
docker compose exec airflow-scheduler airflow dags test nyc_civic_daily_elt 2025-11-17

# Run 2 (Idempotency check): re-running the same logical date produces 0 duplicate rows
docker compose exec airflow-scheduler airflow dags test nyc_civic_daily_elt 2025-11-17
```

Verify row counts and zero duplicates directly in PostgreSQL:
```bash
docker compose exec warehouse-db psql -U civic_etl -d civic_dw -c "
  SELECT partition_date, COUNT(*) AS rows, COUNT(DISTINCT unique_key) AS distinct_keys
  FROM raw.nyc_311_requests
  GROUP BY partition_date
  ORDER BY partition_date;
"
```

### 4. Running Against Amazon Redshift (OLAP)
To target an Amazon Redshift cluster while keeping PostgreSQL in Docker as the auxiliary OLTP source:
1. Set `WAREHOUSE_TYPE=redshift`, `DBT_TARGET=redshift`, `WAREHOUSE_HOST`, `WAREHOUSE_PORT=5439`, `WAREHOUSE_DB`, `WAREHOUSE_USER`, `WAREHOUSE_PASSWORD`, `WAREHOUSE_RAW_SCHEMA=<assigned_schema>`, and `WAREHOUSE_SCHEMA=<assigned_schema>` in `.env`.
2. Run the isolated dbt build against Redshift:
   ```bash
   make dbt-install
   DBT_TARGET=redshift make dbt-build
   ```

### 5. Local Development & Quality Checks
```bash
make install      # Sync locked Python 3.12 dependencies with uv
make check        # Run ruff (incl. PEP 257 docstrings), mypy --strict, and pytest (>= 80% coverage)
make benchmark    # Run 3-tier Polars vs. pandas performance & DB bridge compatibility benchmark
make dbt-install  # Create isolated .dbt_venv with dbt-core, dbt-postgres, dbt-redshift
make dbt-build    # Run staging views, SCD2 snapshot, Star Schema marts, and 51 data tests
make down         # Stop containers while preserving persistent Docker volumes
```

---

## Key Technical Design Decisions

1. **OLTP vs. OLAP Separation (PostgreSQL + Amazon Redshift):**
   PostgreSQL 16 in Docker serves as an auxiliary transactional source (`ops.agency_sla_targets`, initialized via `docker/postgres/init_oltp.sql`) and local `dev` sandbox, while **Amazon Redshift** acts as the columnar OLAP Data Warehouse (`DBT_TARGET=redshift`). Keeping SQL portable across both engines enables fast offline development with zero cloud cost and seamless promotion to Redshift.
2. **Idempotent `DELETE + INSERT` Loads & Redshift `execute_values`:**
   Instead of PostgreSQL-only `ON CONFLICT`, every raw load executes `DELETE FROM <schema>.<table> WHERE partition_date = :ds` followed by batched `INSERT` inside a single atomic transaction. For Redshift, the loader automatically switches to `psycopg2.extras.execute_values` with TLS (`sslmode=require`) and double-quoted schema identifiers (supporting numeric-prefixed shared schemas and bypassing SQLAlchemy's PostgreSQL 9+ `standard_conforming_strings` check).
3. **Parquet Staging Layer:**
   Normalized daily extracts are written as Apache Parquet (`pyarrow`) partitioned by `dt=YYYY-MM-DD`, preserving native UTC timestamps and numeric types with columnar compression while keeping Airflow XComs strictly lightweight (file paths and row counts only).
4. **Deterministic Airflow 3 Windowing (`airflow.sdk` + `CronDataIntervalTimetable`):**
   Every task derives its window from `data_interval_start` — never `date.today()` — enabling safe retries and historical backfills. Heavy libraries (`pandas`, `requests`, `sqlalchemy`) are imported inside `@task` functions to keep DAG Processor parse times near zero.
5. **Isolated `/opt/dbt_venv` Inside Airflow 3:**
   `dbt-core`, `dbt-postgres`, and `dbt-redshift` are installed in a dedicated virtual environment (`/opt/dbt_venv`) inside `docker/airflow/Dockerfile` to eliminate Python dependency conflicts with Apache Airflow 3. `dbt build` runs models, the SCD Type 2 snapshot (`snap_service_request_status`), and 51 schema/relationship/singular tests in topological order, blocking downstream marts if upstream quality checks fail.
6. **Continuous Integration & Secret Protection:**
   GitHub Actions enforces `ruff` (including PEP 257 `D` docstring rules), `mypy --strict`, `pytest` with `--cov-fail-under=80` (currently **~96% coverage**), `uv build`, dual-target `dbt parse` (`dev` + `redshift`), and full-history **Gitleaks** secret scanning on every pull request, backed by branch protection on `main`.
7. **Polars vs. Pandas Compatibility & Break-Even Evaluation (`explorations/`):**
   A dual-engine transformation layer (`--engine pandas|polars`) and empirical benchmark suite ([`explorations/README.md`](explorations/README.md)) measure real savings alongside downstream bridge costs: Polars shrinks Parquet staging files by **32%–71%**, accelerates Redshift `psycopg2` tuple preparation by **4.19x** (`2.68x` net E2E at ~400k rows), and unlocks **11.4x** JSON ingestion when bypassing Python `dict` parsing — while confirming that `pandas` remains a pragmatic default for lightweight daily (`~13k` row) SQLAlchemy runs.
