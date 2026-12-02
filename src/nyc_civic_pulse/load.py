"""Idempotent Parquet-to-raw Data Warehouse loader (PostgreSQL & Redshift compatible)."""

from __future__ import annotations

import logging
from datetime import date
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from nyc_civic_pulse.config import WarehouseSettings, load_warehouse_settings
from nyc_civic_pulse.transform import NYC_311_COLUMNS, WEATHER_COLUMNS

logger = logging.getLogger(__name__)

RAW_SCHEMA: str = "raw"
NYC_311_RAW_TABLE: str = "nyc_311_requests"
WEATHER_RAW_TABLE: str = "nyc_hourly_weather"
DEFAULT_CHUNK_SIZE: int = 1000

NYC_311_RAW_DDL: str = f"""
CREATE TABLE IF NOT EXISTS {RAW_SCHEMA}.{NYC_311_RAW_TABLE} (
    unique_key VARCHAR(32) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    closed_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL,
    agency VARCHAR(64),
    agency_name VARCHAR(255),
    complaint_type VARCHAR(255),
    descriptor VARCHAR(512),
    borough VARCHAR(64),
    incident_zip VARCHAR(32),
    status VARCHAR(64),
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    partition_date DATE NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""

WEATHER_RAW_DDL: str = f"""
CREATE TABLE IF NOT EXISTS {RAW_SCHEMA}.{WEATHER_RAW_TABLE} (
    borough VARCHAR(64) NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    temperature_c DOUBLE PRECISION,
    precipitation_mm DOUBLE PRECISION,
    wind_speed_kmh DOUBLE PRECISION,
    weather_code BIGINT,
    partition_date DATE NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""


def create_warehouse_engine(settings: WarehouseSettings) -> Engine:
    """Create a SQLAlchemy Engine for the configured Data Warehouse.

    Args:
        settings: Decoupled warehouse connection settings.

    Returns:
        Configured SQLAlchemy Engine with `pool_pre_ping` enabled.
    """
    return create_engine(settings.build_sqlalchemy_url(), pool_pre_ping=True)


def _load_parquet_partition(
    parquet_path: Path,
    table_name: str,
    table_ddl: str,
    expected_columns: list[str],
    partition_date: date,
    engine: Engine,
) -> int:
    """Load one daily Parquet partition into `raw.<table_name>` idempotently.

    Executes schema/table DDL, deletes any prior rows matching `partition_date`,
    and inserts the new batch inside a single atomic transaction. Using
    `DELETE + INSERT` ensures portability across PostgreSQL and Amazon Redshift.

    Args:
        parquet_path: Path to the staged `.parquet` file.
        table_name: Target table name inside the `raw` schema.
        table_ddl: Portable `CREATE TABLE IF NOT EXISTS` statement.
        expected_columns: Ordered subset of columns expected in the Parquet file.
        partition_date: Logical partition date being replaced.
        engine: Active SQLAlchemy Engine connected to the warehouse.

    Returns:
        Number of rows inserted into `raw.<table_name>`.

    Raises:
        FileNotFoundError: If `parquet_path` does not exist.
    """
    if not parquet_path.exists():
        raise FileNotFoundError(f"Staging Parquet file not found: {parquet_path}")

    df = pd.read_parquet(parquet_path)
    load_df = df[expected_columns].copy() if not df.empty else df

    with engine.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA};"))
        conn.execute(text(table_ddl))
        conn.execute(
            text(f"DELETE FROM {RAW_SCHEMA}.{table_name} WHERE partition_date = :partition_date;"),
            {"partition_date": partition_date},
        )
        if not load_df.empty:
            load_df.to_sql(
                name=table_name,
                con=conn,
                schema=RAW_SCHEMA,
                if_exists="append",
                index=False,
                method="multi",
                chunksize=DEFAULT_CHUNK_SIZE,
            )

    row_count = len(load_df)
    logger.info(
        "Loaded %d rows into %s.%s for partition_date=%s.",
        row_count,
        RAW_SCHEMA,
        table_name,
        partition_date.isoformat(),
    )
    return row_count


def load_nyc_311_parquet(
    parquet_path: Path,
    partition_date: date,
    settings: WarehouseSettings | None = None,
    engine: Engine | None = None,
) -> int:
    """Idempotently load a daily NYC 311 Parquet file into `raw.nyc_311_requests`.

    Args:
        parquet_path: Path to `requests.parquet` for `partition_date`.
        partition_date: Logical UTC date of the partition being loaded.
        settings: Optional WarehouseSettings (loaded from env if omitted).
        engine: Optional pre-built SQLAlchemy Engine (useful for testing/reuse).

    Returns:
        Number of rows loaded.
    """
    owns_engine = engine is None
    active_engine = engine or create_warehouse_engine(settings or load_warehouse_settings())
    try:
        return _load_parquet_partition(
            parquet_path=parquet_path,
            table_name=NYC_311_RAW_TABLE,
            table_ddl=NYC_311_RAW_DDL,
            expected_columns=NYC_311_COLUMNS,
            partition_date=partition_date,
            engine=active_engine,
        )
    finally:
        if owns_engine:
            active_engine.dispose()


def load_weather_parquet(
    parquet_path: Path,
    partition_date: date,
    settings: WarehouseSettings | None = None,
    engine: Engine | None = None,
) -> int:
    """Idempotently load a daily weather Parquet file into `raw.nyc_hourly_weather`.

    Args:
        parquet_path: Path to `hourly.parquet` for `partition_date`.
        partition_date: Logical UTC date of the partition being loaded.
        settings: Optional WarehouseSettings (loaded from env if omitted).
        engine: Optional pre-built SQLAlchemy Engine (useful for testing/reuse).

    Returns:
        Number of rows loaded.
    """
    owns_engine = engine is None
    active_engine = engine or create_warehouse_engine(settings or load_warehouse_settings())
    try:
        return _load_parquet_partition(
            parquet_path=parquet_path,
            table_name=WEATHER_RAW_TABLE,
            table_ddl=WEATHER_RAW_DDL,
            expected_columns=WEATHER_COLUMNS,
            partition_date=partition_date,
            engine=active_engine,
        )
    finally:
        if owns_engine:
            active_engine.dispose()
