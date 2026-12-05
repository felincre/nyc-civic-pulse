"""Offline unit tests for auxiliary OLTP extractor and Redshift single-schema loader."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from nyc_civic_pulse.config import OltpSettings, WarehouseSettings, load_oltp_settings
from nyc_civic_pulse.load import AGENCY_SLA_RAW_TABLE, load_agency_sla_parquet
from nyc_civic_pulse.oltp import AGENCY_SLA_COLUMNS, extract_agency_sla_targets
from nyc_civic_pulse.transform import write_staging_parquet


class _SpyConn:
    """In-memory spy recording executed SQL statements."""

    def __init__(self) -> None:
        self.executed: list[tuple[str, dict[str, Any] | None]] = []

    def execute(self, statement: Any, params: dict[str, Any] | None = None) -> None:
        self.executed.append((str(statement), params))


class _SpyEngine:
    """Minimal SQLAlchemy Engine stub supporting `begin()` and `connect()`."""

    def __init__(self) -> None:
        self.conn = _SpyConn()

    @contextmanager
    def begin(self) -> Any:
        yield self.conn

    @contextmanager
    def connect(self) -> Any:
        yield self.conn


def test_oltp_settings_and_redshift_connect_args(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify OLTP env loader and TLS enforcement for Redshift connections."""
    monkeypatch.setenv("OLTP_HOST", "oltp-db")
    monkeypatch.setenv("OLTP_PORT", "5432")
    monkeypatch.setenv("OLTP_DB", "civic_oltp")
    monkeypatch.setenv("OLTP_USER", "oltp_reader")
    monkeypatch.setenv("OLTP_PASSWORD", "local_only")

    oltp = load_oltp_settings()
    assert oltp == OltpSettings("oltp-db", 5432, "civic_oltp", "oltp_reader", "local_only")
    assert oltp.build_sqlalchemy_url().host == "oltp-db"

    pg = WarehouseSettings("postgres", "localhost", 5433, "civic_dw", "u", "p")
    rs = WarehouseSettings("redshift", "rs.aws", 5439, "pda", "u", "p", raw_schema="my_schema")
    assert pg.connect_args() == {}
    assert rs.connect_args() == {"sslmode": "require"}


def test_extract_agency_sla_targets_normalizes_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify OLTP SLA extractor normalizes columns and stamps partition_date."""
    sample = pd.DataFrame(
        [
            {
                "agency": " nypd ",
                "department_group": " Public Safety ",
                "target_sla_hours": 8,
                "priority_tier": "high",
                "updated_at": datetime(2025, 11, 15, 0, 0, tzinfo=UTC),
            }
        ]
    )
    monkeypatch.setattr(pd, "read_sql_query", lambda q, con: sample)

    engine = _SpyEngine()
    df = extract_agency_sla_targets(partition_date=date(2025, 11, 15), engine=engine)  # type: ignore[arg-type]

    assert list(df.columns) == AGENCY_SLA_COLUMNS
    assert len(df) == 1
    assert df.loc[0, "agency"] == "NYPD"
    assert df.loc[0, "priority_tier"] == "HIGH"
    assert df.loc[0, "target_sla_hours"] == 8.0
    assert df.loc[0, "partition_date"] == date(2025, 11, 15)


def test_load_agency_sla_on_redshift_skips_create_schema(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Redshift target writes into assigned schema without running CREATE SCHEMA."""
    df = pd.DataFrame(
        [
            {
                "agency": "NYPD",
                "department_group": "Public Safety",
                "target_sla_hours": 8.0,
                "priority_tier": "HIGH",
                "updated_at": pd.Timestamp("2025-11-15T00:00:00Z").as_unit("us"),
                "partition_date": date(2025, 11, 15),
            }
        ]
    )
    pq = write_staging_parquet(df, tmp_path / "sla_targets.parquet")
    to_sql_calls: list[dict[str, Any]] = []
    monkeypatch.setattr(
        pd.DataFrame,
        "to_sql",
        lambda self, name, con, **kw: to_sql_calls.append({"name": name, **kw}),
    )

    rs_settings = WarehouseSettings(
        "redshift", "rs.aws", 5439, "pda", "u", "p", raw_schema="assigned_schema"
    )
    engine = _SpyEngine()
    loaded = load_agency_sla_parquet(
        pq,
        partition_date=date(2025, 11, 15),
        settings=rs_settings,
        engine=engine,  # type: ignore[arg-type]
    )

    assert loaded == 1
    assert len(engine.conn.executed) == 2  # CREATE TABLE + DELETE (no CREATE SCHEMA)
    assert f"CREATE TABLE IF NOT EXISTS assigned_schema.{AGENCY_SLA_RAW_TABLE}" in (
        engine.conn.executed[0][0]
    )
    assert f"DELETE FROM assigned_schema.{AGENCY_SLA_RAW_TABLE}" in engine.conn.executed[1][0]
    assert to_sql_calls[0]["schema"] == "assigned_schema"


def test_load_parquet_redshift_uses_psycopg2_and_quoted_schema(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Redshift path uses psycopg2 execute_values with double-quoted schema."""
    df = pd.DataFrame(
        [
            {
                "agency": "FDNY",
                "department_group": "Public Safety",
                "target_sla_hours": 4.0,
                "priority_tier": "CRITICAL",
                "updated_at": pd.Timestamp("2025-11-15T00:00:00Z").as_unit("us"),
                "partition_date": date(2025, 11, 15),
            }
        ]
    )
    pq = write_staging_parquet(df, tmp_path / "sla_rs.parquet")
    executed_sql: list[str] = []
    inserted_batches: list[list[tuple[Any, ...]]] = []

    class _FakeCursor:
        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def execute(self, sql: str, params: Any = None) -> None:
            executed_sql.append(sql)

    class _FakeConn:
        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

        def close(self) -> None:
            return None

    monkeypatch.setattr("nyc_civic_pulse.load.psycopg2.connect", lambda **kw: _FakeConn())
    monkeypatch.setattr(
        "nyc_civic_pulse.load.execute_values",
        lambda cur, sql, recs, page_size=500: (
            executed_sql.append(sql),
            inserted_batches.append(recs),
        ),
    )

    rs_settings = WarehouseSettings(
        "redshift", "rs.aws", 5439, "pda", "u", "p", raw_schema="2026_demo_schema"
    )
    loaded = load_agency_sla_parquet(pq, partition_date=date(2025, 11, 15), settings=rs_settings)

    assert loaded == 1
    assert '"2026_demo_schema".agency_sla_targets' in executed_sql[0]
    assert 'DELETE FROM "2026_demo_schema".agency_sla_targets' in executed_sql[1]
    assert 'INSERT INTO "2026_demo_schema".agency_sla_targets' in executed_sql[2]
    assert len(inserted_batches[0]) == 1
