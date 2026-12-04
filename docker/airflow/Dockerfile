FROM apache/airflow:3.0.1-python3.12

USER root
RUN mkdir -p /opt/dbt_venv /opt/airflow/app && chown -R airflow:0 /opt/dbt_venv /opt/airflow/app

USER airflow

# 1. Isolated dbt Core virtualenv (prevents dependency conflicts with Airflow 3)
COPY --chown=airflow:0 dbt/requirements.txt /tmp/dbt-requirements.txt
RUN python -m venv /opt/dbt_venv \
    && /opt/dbt_venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/dbt_venv/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt

# 2. Install nyc-civic-pulse runtime dependencies respecting Airflow 3 constraints
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.0.1/constraints-3.12.txt" \
    pandas pyarrow python-dotenv psycopg2-binary

# 3. Install nyc-civic-pulse package (code layer last for optimal Docker build cache)
COPY --chown=airflow:0 pyproject.toml /opt/airflow/app/pyproject.toml
COPY --chown=airflow:0 src/ /opt/airflow/app/src/
RUN pip install --no-cache-dir --no-deps /opt/airflow/app
