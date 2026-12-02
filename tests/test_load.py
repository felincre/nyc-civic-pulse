"""Offline unit tests for WarehouseSettings and idempotent raw loaders."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from nyc_civic_pulse.config import WarehouseSettings
from nyc_civic_pulse.load import (
    NYC_311_RAW_TABLE,
    RAW_SCHEMA,
    WEATHER_RAW_TABLE,
    load_nyc_311_parquet,
    load_weather_parquet,
)
from nyc_civic_pulse.transform import (
    transform_nyc_311,
    transform_weather,
    write_staging_parquet,
)


class _DummyConnection:
    """In-memory spy recording executed SQL statements and parameters."""

    def __init__(self) -> None:
        self.executed: list[tuple[str, dict[str, Any] | None]] = []

    def execute(self, statement: Any, params: dict[str, Any] | None = None) -> None:
        self.executed.append((str(statement), params))


class _DummyEngine:
    """Minimal SQLAlchemy Engine stub supporting `with engine.begin()`."""

    def __init__(self) -> None:
        self.conn = _DummyConnection()

    @contextmanager
    def begin(self) -> Any:
        yield self.conn


def test_warehouse_settings_builds_urls_for_postgres_and_redshift() -> None:
    """Verify URL builder supports both PostgreSQL and Redshift targets."""
    pg = WarehouseSettings("postgres", "localhost", 5433, "civic_dw", "user", "s3cr3t!")
    rs = WarehouseSettings("redshift", "cluster.aws", 5439, "dev", "rs_user", "pw")

    pg_url = pg.build_sqlalchemy_url()
    rs_url = rs.build_sqlalchemy_url()

    assert pg_url.drivername == "postgresql+psycopg2"
    assert pg_url.host == "localhost"
    assert pg_url.port == 5433
    assert rs_url.drivername == "postgresql+psycopg2"
    assert rs_url.port == 5439


def test_warehouse_settings_rejects_unknown_backend() -> None:
    """Verify unsupported WAREHOUSE_TYPE raises a clear ValueError."""
    bad = WarehouseSettings("mysql", "localhost", 3306, "db", "u", "p")
    with pytest.raises(ValueError, match="Unsupported WAREHOUSE_TYPE"):
        bad.build_sqlalchemy_url()


def test_load_nyc_311_raises_on_missing_parquet(tmp_path: Path) -> None:
    """Verify loader fails early when the staged Parquet file does not exist."""
    engine = _DummyEngine()
    with pytest.raises(FileNotFoundError):
        load_nyc_311_parquet(
            tmp_path / "missing.parquet",
            partition_date=date(2025, 11, 15),
            engine=engine,  # type: ignore[arg-type]
        )


def test_load_nyc_311_executes_ddl_delete_and_insert(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify transactional CREATE SCHEMA, CREATE TABLE, DELETE partition, and INSERT."""
    df = transform_nyc_311(
        [
            {
                "unique_key": "5001",
                "created_date": "2025-11-15T08:00:00.000",
                "agency": "NYPD",
                "agency_name": "NYPD",
                "complaint_type": "Noise - Residential",
                "borough": "BROOKLYN",
                "status": "Open",
                "latitude": "40.68",
                "longitude": "-73.94",
            }
        ],
        partition_date=date(2025, 11, 15),
    )
    parquet_path = write_staging_parquet(df, tmp_path / "requests.parquet")

    to_sql_calls: list[dict[str, Any]] = []

    def fake_to_sql(self: pd.DataFrame, name: str, con: Any, **kwargs: Any) -> None:
        to_sql_calls.append({"name": name, "rows": len(self), **kwargs})

    monkeypatch.setattr(pd.DataFrame, "to_sql", fake_to_sql)

    engine = _DummyEngine()
    loaded = load_nyc_311_parquet(
        parquet_path,
        partition_date=date(2025, 11, 15),
        engine=engine,  # type: ignore[arg-type]
    )

    assert loaded == 1
    assert len(engine.conn.executed) == 3
    assert f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA}" in engine.conn.executed[0][0]
    expected_table = f"{RAW_SCHEMA}.{NYC_311_RAW_TABLE}"
    assert f"CREATE TABLE IF NOT EXISTS {expected_table}" in engine.conn.executed[1][0]
    assert f"DELETE FROM {expected_table}" in engine.conn.executed[2][0]
    assert engine.conn.executed[2][1] == {"partition_date": date(2025, 11, 15)}
    assert len(to_sql_calls) == 1
    assert to_sql_calls[0]["name"] == NYC_311_RAW_TABLE
    assert to_sql_calls[0]["schema"] == RAW_SCHEMA
    assert to_sql_calls[0]["if_exists"] == "append"
    assert to_sql_calls[0]["rows"] == 1


def test_load_weather_empty_parquet_deletes_partition_and_skips_insert(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify empty staging Parquet still clears the partition without calling to_sql."""
    empty_df = transform_weather([], partition_date=date(2025, 11, 15))
    parquet_path = write_staging_parquet(empty_df, tmp_path / "hourly.parquet")

    called = {"to_sql": False}

    def fail_if_called(self: pd.DataFrame, *args: Any, **kwargs: Any) -> None:
        called["to_sql"] = True

    monkeypatch.setattr(pd.DataFrame, "to_sql", fail_if_called)

    engine = _DummyEngine()
    loaded = load_weather_parquet(
        parquet_path,
        partition_date=date(2025, 11, 15),
        engine=engine,  # type: ignore[arg-type]
    )

    assert loaded == 0
    assert called["to_sql"] is False
    assert f"DELETE FROM {RAW_SCHEMA}.{WEATHER_RAW_TABLE}" in engine.conn.executed[2][0]
