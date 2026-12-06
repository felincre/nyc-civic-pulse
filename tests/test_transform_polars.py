"""Parity unit tests verifying Polars transformations match pandas output and Parquet schema."""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd
import polars as pl
import pytest

from nyc_civic_pulse.cli import main, run_daily_extract_transform
from nyc_civic_pulse.config import Settings
from nyc_civic_pulse.transform import (
    NYC_311_COLUMNS,
    WEATHER_COLUMNS,
    transform_nyc_311,
    transform_weather,
    write_staging_parquet,
)
from nyc_civic_pulse.transform_polars import (
    transform_nyc_311_polars,
    transform_weather_polars,
    write_staging_parquet_polars,
)


def test_polars_nyc_311_matches_pandas_row_for_row(tmp_path: Path) -> None:
    """Verify Polars 311 normalization matches pandas across dirty, duplicate, and sparse rows."""
    records: list[dict[str, Any]] = [
        {
            "unique_key": "2002",
            "created_date": "2025-11-15T08:30:00.000",
            "agency": "dot",
            "agency_name": " Department of Transportation ",
            "complaint_type": "Street Condition",
            "descriptor": "",
            "borough": "brooklyn",
            "incident_zip": "11201",
            "status": "in progress",
            "latitude": "40.69",
            "longitude": "-73.99",
            "extra_nested_col": {"type": "Point"},
        },
        {
            "unique_key": "1001",
            "created_date": "2025-11-15T10:00:00.000",
            "resolution_action_updated_date": "2025-11-15T11:00:00.000",
            "agency": "nypd",
            "agency_name": "NYPD",
            "complaint_type": "Noise - Residential",
            "borough": "Unspecified",
            "status": "open",
            "latitude": "40.75",
            "longitude": "-73.98",
        },
        {
            "unique_key": "1001",
            "created_date": "2025-11-15T10:00:00.000",
            "closed_date": "2025-11-15T14:00:00.000",
            "resolution_action_updated_date": "2025-11-15T14:00:00Z",
            "agency": "nypd",
            "agency_name": "NYPD",
            "complaint_type": "Noise - Residential",
            "borough": "  manhattan ",
            "status": "closed",
            "latitude": 40.75,
            "longitude": -73.98,
        },
        {
            "unique_key": None,
            "created_date": "2025-11-15T12:00:00.000",
        },
        {
            "unique_key": "3003",
            "created_date": "invalid-date",
        },
    ]
    target = date(2025, 11, 15)

    pd_df = transform_nyc_311(records, partition_date=target)
    pl_df = transform_nyc_311_polars(records, partition_date=target)

    assert pl_df.columns == NYC_311_COLUMNS
    assert pl_df.height == len(pd_df) == 2

    pd_parquet = write_staging_parquet(pd_df, tmp_path / "pd_requests.parquet")
    pl_parquet = write_staging_parquet_polars(pl_df, tmp_path / "pl_requests.parquet")

    # Downstream loader (`load.py`) reads Parquet with `pd.read_parquet`
    pd_roundtrip = pd.read_parquet(pd_parquet)
    pl_roundtrip = pd.read_parquet(pl_parquet)

    pd.testing.assert_frame_equal(pl_roundtrip, pd_roundtrip, check_dtype=False)


def test_polars_empty_and_all_invalid_inputs_preserve_schema() -> None:
    """Verify empty or all-null inputs produce typed zero-row Polars DataFrames."""
    target = date(2025, 11, 15)

    empty_311 = transform_nyc_311_polars([], partition_date=target)
    assert empty_311.is_empty()
    assert empty_311.columns == NYC_311_COLUMNS

    all_null_311 = transform_nyc_311_polars([{"unique_key": None}], partition_date=target)
    assert all_null_311.is_empty()
    assert all_null_311.columns == NYC_311_COLUMNS

    empty_weather = transform_weather_polars(
        [{"borough": "BRONX", "payload": {"hourly": {"time": []}}}],
        partition_date=target,
    )
    assert empty_weather.is_empty()
    assert empty_weather.columns == WEATHER_COLUMNS


def test_polars_weather_matches_pandas_and_roundtrips_parquet(tmp_path: Path) -> None:
    """Verify Polars weather flattening, deduplication, and Parquet compatibility."""
    payloads: list[dict[str, Any]] = [
        {
            "borough": " manhattan ",
            "payload": {
                "hourly": {
                    "time": ["2025-11-15T00:00", "2025-11-15T01:00", "2025-11-15T01:00"],
                    "temperature_2m": [11.2, 10.5, 10.8],
                    "precipitation": [0.0, 0.2, 0.4],
                    "wind_speed_10m": [14.5, 15.0, 16.0],
                    "weather_code": [1, None, 61],
                }
            },
        }
    ]
    target = date(2025, 11, 15)

    pd_df = transform_weather(payloads, partition_date=target)
    pl_df = transform_weather_polars(payloads, partition_date=target)

    assert pl_df.columns == WEATHER_COLUMNS
    assert pl_df.height == len(pd_df) == 2

    pl_path = write_staging_parquet_polars(pl_df, tmp_path / "hourly.parquet")
    loaded_by_polars = pl.read_parquet(pl_path)
    loaded_by_pandas = pd.read_parquet(pl_path)

    assert loaded_by_polars.height == 2
    pd.testing.assert_frame_equal(loaded_by_pandas, pd_df, check_dtype=False)


def test_cli_supports_polars_engine(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify `--engine polars` runs end-to-end through CLI extraction and staging."""
    settings = Settings(tmp_path / "staging", "", 5.0, 2, 0.0, 100)
    monkeypatch.setattr("nyc_civic_pulse.cli.load_settings", lambda: settings)
    monkeypatch.setattr(
        "nyc_civic_pulse.cli.extract_nyc_311_requests",
        lambda d, s: [
            {
                "unique_key": "7777",
                "created_date": "2025-11-15T09:00:00.000",
                "agency": "DSNY",
                "borough": "BRONX",
                "status": "Open",
            }
        ],
    )
    monkeypatch.setattr(
        "nyc_civic_pulse.cli.extract_hourly_weather",
        lambda d, s: [
            {
                "borough": "BRONX",
                "payload": {
                    "hourly": {
                        "time": ["2025-11-15T09:00"],
                        "temperature_2m": [12.0],
                        "precipitation": [0.0],
                        "wind_speed_10m": [8.0],
                        "weather_code": [2],
                    }
                },
            }
        ],
    )

    monkeypatch.setattr(
        sys,
        "argv",
        ["nyc-civic-pulse", "--date", "2025-11-15", "--engine", "polars"],
    )
    main()

    path_311, path_weather = run_daily_extract_transform(
        date(2025, 11, 15),
        settings=settings,
        engine="polars",
    )
    assert path_311.exists()
    assert path_weather.exists()
    assert pl.read_parquet(path_311).height == 1
    assert pl.read_parquet(path_weather).height == 1
