"""Idempotent Parquet-to-raw Data Warehouse loader (PostgreSQL & Redshift compatible)."""

from __future__ import annotations

import logging
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from nyc_civic_pulse.config import WarehouseSettings, load_warehouse_settings
from nyc_civic_pulse.oltp import AGENCY_SLA_COLUMNS
from nyc_civic_pulse.transform import NYC_311_COLUMNS, WEATHER_COLUMNS

logger = logging.getLogger(__name__)

RAW_SCHEMA: str = "raw"
NYC_311_RAW_TABLE: str = "nyc_311_requests"
WEATHER_RAW_TABLE: str = "nyc_hourly_weather"
AGENCY_SLA_RAW_TABLE: str = "agency_sla_targets"
DEFAULT_CHUNK_SIZE: int = 500

NYC_311_RAW_DDL_TEMPLATE: str = """
CREATE TABLE IF NOT EXISTS {schema}.{table} (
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

WEATHER_RAW_DDL_TEMPLATE: str = """
CREATE TABLE IF NOT EXISTS {schema}.{table} (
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

AGENCY_SLA_RAW_DDL_TEMPLATE: str = """
CREATE TABLE IF NOT EXISTS {schema}.{table} (
    agency VARCHAR(64) NOT NULL,
    department_group VARCHAR(128) NOT NULL,
    target_sla_hours DOUBLE PRECISION NOT NULL,
    priority_tier VARCHAR(32) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    partition_date DATE NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""


def create_warehouse_engine(settings: WarehouseSettings) -> Engine:
    """Create a SQLAlchemy Engine for the configured Data Warehouse.

    Args:
        settings: Decoupled warehouse connection settings.

    Returns:
        Configured SQLAlchemy Engine with `pool_pre_ping` and TLS (on Redshift).
    """
    return create_engine(
        settings.build_sqlalchemy_url(),
        connect_args=settings.connect_args(),
        pool_pre_ping=True,
    )


def _load_parquet_partition(
    parquet_path: Path,
    table_name: str,
    table_ddl_template: str,
    expected_columns: list[str],
    partition_date: date,
    engine: Engine,
    target_schema: str = RAW_SCHEMA,
    create_schema: bool = True,
) -> int:
    """Load one daily Parquet partition into `<target_schema>.<table_name>` idempotently.

    Executes DDL, deletes any prior rows matching `partition_date`, and inserts
    the new batch inside a single atomic transaction. Using `DELETE + INSERT`
    ensures portability across PostgreSQL and Amazon Redshift.

    Args:
        parquet_path: Path to the staged `.parquet` file.
        table_name: Target table name inside `target_schema`.
        table_ddl_template: Portable `CREATE TABLE IF NOT EXISTS` template.
        expected_columns: Ordered subset of columns expected in the Parquet file.
        partition_date: Logical partition date being replaced.
        engine: Active SQLAlchemy Engine connected to the warehouse.
        target_schema: Target schema (`raw` in Postgres, assigned schema in Redshift).
        create_schema: Whether to run `CREATE SCHEMA IF NOT EXISTS` (False on shared Redshift).

    Returns:
        Number of rows inserted into `<target_schema>.<table_name>`.

    Raises:
        FileNotFoundError: If `parquet_path` does not exist.
    """
    if not parquet_path.exists():
        raise FileNotFoundError(f"Staging Parquet file not found: {parquet_path}")

    df = pd.read_parquet(parquet_path)
    load_df = df[expected_columns].copy() if not df.empty else df
    table_ddl = table_ddl_template.format(schema=target_schema, table=table_name)

    with engine.begin() as conn:
        if create_schema:
            conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {target_schema};"))
        conn.execute(text(table_ddl))
        conn.execute(
            text(
                f"DELETE FROM {target_schema}.{table_name} WHERE partition_date = :partition_date;"
            ),
            {"partition_date": partition_date},
        )
        if not load_df.empty:
            load_df.to_sql(
                name=table_name,
                con=conn,
                schema=target_schema,
                if_exists="append",
                index=False,
                method="multi",
                chunksize=DEFAULT_CHUNK_SIZE,
            )

    row_count = len(load_df)
    logger.info(
        "Loaded %d rows into %s.%s for partition_date=%s.",
        row_count,
        target_schema,
        table_name,
        partition_date.isoformat(),
    )
    return row_count


def _resolve_schema_and_mode(
    settings: WarehouseSettings | None,
) -> tuple[str, bool]:
    """Return `(target_schema, should_create_schema)` from settings or defaults."""
    if settings is None:
        return RAW_SCHEMA, True
    return settings.raw_schema, settings.warehouse_type != "redshift"


def _load_parquet_redshift(
    parquet_path: Path,
    table_name: str,
    table_ddl_template: str,
    expected_columns: list[str],
    partition_date: date,
    settings: WarehouseSettings,
) -> int:
    """Load one daily Parquet partition into Amazon Redshift via psycopg2 execute_values.

    Bypasses SQLAlchemy's PostgreSQL 9+ dialect inspection (`standard_conforming_strings`),
    enforces TLS (`sslmode=require`), and runs atomic `DELETE + INSERT` inside one transaction.

    Args:
        parquet_path: Path to the staged `.parquet` file.
        table_name: Target table name inside `settings.raw_schema`.
        table_ddl_template: Portable `CREATE TABLE IF NOT EXISTS` template.
        expected_columns: Ordered list of columns to insert.
        partition_date: Logical partition date being replaced.
        settings: Redshift WarehouseSettings with assigned `raw_schema`.

    Returns:
        Number of rows inserted into Redshift.

    Raises:
        FileNotFoundError: If `parquet_path` does not exist.
    """
    if not parquet_path.exists():
        raise FileNotFoundError(f"Staging Parquet file not found: {parquet_path}")

    df = pd.read_parquet(parquet_path)
    load_df = df[expected_columns].copy() if not df.empty else df
    target_schema = settings.raw_schema
    quoted_schema = f'"{target_schema}"'
    table_ddl = table_ddl_template.format(schema=quoted_schema, table=table_name)

    conn = psycopg2.connect(
        host=settings.host,
        port=settings.port,
        dbname=settings.database,
        user=settings.user,
        password=settings.password,
        sslmode="require",
        connect_timeout=15,
    )
    try:
        with conn, conn.cursor() as cur:
            cur.execute(table_ddl)
            cur.execute(
                f"DELETE FROM {quoted_schema}.{table_name} WHERE partition_date = %s;",
                (partition_date,),
            )
            if not load_df.empty:
                # Convert pandas NA/NaT/NaN to Python None for psycopg2
                records: list[tuple[Any, ...]] = [
                    tuple(None if pd.isna(v) else v for v in row)
                    for row in load_df.itertuples(index=False, name=None)
                ]
                col_list = ", ".join(expected_columns)
                insert_sql = f"INSERT INTO {quoted_schema}.{table_name} ({col_list}) VALUES %s"
                execute_values(cur, insert_sql, records, page_size=DEFAULT_CHUNK_SIZE)
    finally:
        conn.close()

    row_count = len(load_df)
    logger.info(
        "Loaded %d rows into Redshift %s.%s for partition_date=%s.",
        row_count,
        target_schema,
        table_name,
        partition_date.isoformat(),
    )
    return row_count


def _dispatch_load(
    parquet_path: Path,
    table_name: str,
    table_ddl_template: str,
    expected_columns: list[str],
    partition_date: date,
    settings: WarehouseSettings | None,
    engine: Engine | None,
) -> int:
    """Dispatch Parquet load to Redshift (`psycopg2`) or PostgreSQL (`SQLAlchemy`)."""
    owns_engine = engine is None
    resolved_settings = settings or (load_warehouse_settings() if owns_engine else None)
    if (
        owns_engine
        and resolved_settings is not None
        and resolved_settings.warehouse_type == "redshift"
    ):
        return _load_parquet_redshift(
            parquet_path=parquet_path,
            table_name=table_name,
            table_ddl_template=table_ddl_template,
            expected_columns=expected_columns,
            partition_date=partition_date,
            settings=resolved_settings,
        )

    active_engine = engine or create_warehouse_engine(
        resolved_settings or load_warehouse_settings()
    )
    target_schema, create_schema = _resolve_schema_and_mode(resolved_settings)
    try:
        return _load_parquet_partition(
            parquet_path=parquet_path,
            table_name=table_name,
            table_ddl_template=table_ddl_template,
            expected_columns=expected_columns,
            partition_date=partition_date,
            engine=active_engine,
            target_schema=target_schema,
            create_schema=create_schema,
        )
    finally:
        if owns_engine:
            active_engine.dispose()


def load_nyc_311_parquet(
    parquet_path: Path,
    partition_date: date,
    settings: WarehouseSettings | None = None,
    engine: Engine | None = None,
) -> int:
    """Idempotently load a daily NYC 311 Parquet file into `nyc_311_requests`.

    Args:
        parquet_path: Path to `requests.parquet` for `partition_date`.
        partition_date: Logical UTC date of the partition being loaded.
        settings: Optional WarehouseSettings (loaded from env if omitted).
        engine: Optional pre-built SQLAlchemy Engine (useful for testing/reuse).

    Returns:
        Number of rows loaded.
    """
    return _dispatch_load(
        parquet_path=parquet_path,
        table_name=NYC_311_RAW_TABLE,
        table_ddl_template=NYC_311_RAW_DDL_TEMPLATE,
        expected_columns=NYC_311_COLUMNS,
        partition_date=partition_date,
        settings=settings,
        engine=engine,
    )


def load_weather_parquet(
    parquet_path: Path,
    partition_date: date,
    settings: WarehouseSettings | None = None,
    engine: Engine | None = None,
) -> int:
    """Idempotently load a daily weather Parquet file into `nyc_hourly_weather`.

    Args:
        parquet_path: Path to `hourly.parquet` for `partition_date`.
        partition_date: Logical UTC date of the partition being loaded.
        settings: Optional WarehouseSettings (loaded from env if omitted).
        engine: Optional pre-built SQLAlchemy Engine (useful for testing/reuse).

    Returns:
        Number of rows loaded.
    """
    return _dispatch_load(
        parquet_path=parquet_path,
        table_name=WEATHER_RAW_TABLE,
        table_ddl_template=WEATHER_RAW_DDL_TEMPLATE,
        expected_columns=WEATHER_COLUMNS,
        partition_date=partition_date,
        settings=settings,
        engine=engine,
    )


def load_agency_sla_parquet(
    parquet_path: Path,
    partition_date: date,
    settings: WarehouseSettings | None = None,
    engine: Engine | None = None,
) -> int:
    """Idempotently load staged OLTP agency SLA targets into `agency_sla_targets`.

    Args:
        parquet_path: Path to `sla_targets.parquet` for `partition_date`.
        partition_date: Logical UTC date of the partition being loaded.
        settings: Optional WarehouseSettings (loaded from env if omitted).
        engine: Optional pre-built SQLAlchemy Engine (useful for testing/reuse).

    Returns:
        Number of rows loaded.
    """
    return _dispatch_load(
        parquet_path=parquet_path,
        table_name=AGENCY_SLA_RAW_TABLE,
        table_ddl_template=AGENCY_SLA_RAW_DDL_TEMPLATE,
        expected_columns=AGENCY_SLA_COLUMNS,
        partition_date=partition_date,
        settings=settings,
        engine=engine,
    )
