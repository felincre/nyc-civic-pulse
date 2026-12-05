"""Airflow 3 daily incremental ELT DAG for NYC 311 and hourly weather analytics."""

from __future__ import annotations

import logging
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Variable, dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

logger = logging.getLogger(__name__)

DBT_BIN: str = "/opt/dbt_venv/bin/dbt"
DBT_DIR: str = "/opt/airflow/dbt"

DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data_engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}


@dag(
    dag_id="nyc_civic_daily_elt",
    description="Incremental idempotent ELT: NYC 311 + Open-Meteo -> raw -> dbt marts.",
    schedule=CronDataIntervalTimetable("0 6 * * *", timezone="UTC"),
    start_date=datetime(2025, 11, 15, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["nyc_311", "weather", "elt", "dbt"],
)
def nyc_civic_daily_elt() -> None:
    """Define the daily incremental extraction, raw load, and dbt build workflow."""

    @task
    def extract_stage_nyc_311(data_interval_start: Any = None) -> str:
        """Extract NYC 311 requests for `data_interval_start` and stage to Parquet.

        Args:
            data_interval_start: Airflow logical interval start timestamp.

        Returns:
            Filesystem path of the staged Parquet file (lightweight XCom).
        """
        from nyc_civic_pulse.config import load_settings
        from nyc_civic_pulse.extract import extract_nyc_311_requests
        from nyc_civic_pulse.transform import transform_nyc_311, write_staging_parquet

        target_date = data_interval_start.date()
        page_limit = int(Variable.get("nyc_page_limit", default="5000"))
        settings = replace(load_settings(), nyc_page_limit=page_limit)

        raw_records = extract_nyc_311_requests(target_date, settings)
        df = transform_nyc_311(raw_records, partition_date=target_date)
        output_path = (
            settings.staging_dir
            / "nyc_311"
            / f"dt={target_date.isoformat()}"
            / "requests.parquet"
        )
        write_staging_parquet(df, output_path)
        logger.info("Staged %d NYC 311 rows to %s.", len(df), output_path)
        return str(output_path)

    @task
    def extract_stage_weather(data_interval_start: Any = None) -> str:
        """Extract hourly borough weather for `data_interval_start` and stage to Parquet.

        Args:
            data_interval_start: Airflow logical interval start timestamp.

        Returns:
            Filesystem path of the staged Parquet file (lightweight XCom).
        """
        from nyc_civic_pulse.config import load_settings
        from nyc_civic_pulse.extract import extract_hourly_weather
        from nyc_civic_pulse.transform import transform_weather, write_staging_parquet

        target_date = data_interval_start.date()
        settings = load_settings()

        payloads = extract_hourly_weather(target_date, settings)
        df = transform_weather(payloads, partition_date=target_date)
        output_path = (
            settings.staging_dir
            / "weather"
            / f"dt={target_date.isoformat()}"
            / "hourly.parquet"
        )
        write_staging_parquet(df, output_path)
        logger.info("Staged %d weather rows to %s.", len(df), output_path)
        return str(output_path)

    @task
    def extract_stage_agency_sla(data_interval_start: Any = None) -> str:
        """Extract agency SLA catalog from auxiliary OLTP Postgres and stage to Parquet.

        Args:
            data_interval_start: Airflow logical interval start timestamp.

        Returns:
            Filesystem path of the staged Parquet file (lightweight XCom).
        """
        from nyc_civic_pulse.config import load_settings
        from nyc_civic_pulse.oltp import extract_agency_sla_targets
        from nyc_civic_pulse.transform import write_staging_parquet

        target_date = data_interval_start.date()
        settings = load_settings()

        df = extract_agency_sla_targets(partition_date=target_date)
        output_path = (
            settings.staging_dir
            / "agency_sla"
            / f"dt={target_date.isoformat()}"
            / "sla_targets.parquet"
        )
        write_staging_parquet(df, output_path)
        logger.info("Staged %d OLTP agency SLA rows to %s.", len(df), output_path)
        return str(output_path)

    @task
    def load_raw_nyc_311(parquet_path: str, data_interval_start: Any = None) -> int:
        """Idempotently load staged NYC 311 Parquet into `raw.nyc_311_requests`.

        Args:
            parquet_path: Path string returned via XCom from `extract_stage_nyc_311`.
            data_interval_start: Airflow logical interval start timestamp.

        Returns:
            Count of rows loaded into the raw table.
        """
        from nyc_civic_pulse.load import load_nyc_311_parquet

        target_date = data_interval_start.date()
        return load_nyc_311_parquet(Path(parquet_path), partition_date=target_date)

    @task
    def load_raw_weather(parquet_path: str, data_interval_start: Any = None) -> int:
        """Idempotently load staged weather Parquet into `raw.nyc_hourly_weather`.

        Args:
            parquet_path: Path string returned via XCom from `extract_stage_weather`.
            data_interval_start: Airflow logical interval start timestamp.

        Returns:
            Count of rows loaded into the raw table.
        """
        from nyc_civic_pulse.load import load_weather_parquet

        target_date = data_interval_start.date()
        return load_weather_parquet(Path(parquet_path), partition_date=target_date)

    @task
    def load_raw_agency_sla(parquet_path: str, data_interval_start: Any = None) -> int:
        """Idempotently load staged OLTP SLA Parquet into `agency_sla_targets`.

        Args:
            parquet_path: Path string returned via XCom from `extract_stage_agency_sla`.
            data_interval_start: Airflow logical interval start timestamp.

        Returns:
            Count of rows loaded into the warehouse.
        """
        from nyc_civic_pulse.load import load_agency_sla_parquet

        target_date = data_interval_start.date()
        return load_agency_sla_parquet(Path(parquet_path), partition_date=target_date)

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"{DBT_BIN} build "
            f"--project-dir {DBT_DIR} "
            f"--profiles-dir {DBT_DIR} "
            "--target {{ var.value.get('dbt_target', 'dev') }}"
        ),
    )

    loaded_311 = load_raw_nyc_311(extract_stage_nyc_311())
    loaded_weather = load_raw_weather(extract_stage_weather())
    loaded_sla = load_raw_agency_sla(extract_stage_agency_sla())
    [loaded_311, loaded_weather, loaded_sla] >> dbt_build


nyc_civic_daily_elt()
