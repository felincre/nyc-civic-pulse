"""Unit tests for pandas transformations and Parquet staging output."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd

from nyc_civic_pulse.transform import (
    NYC_311_COLUMNS,
    WEATHER_COLUMNS,
    transform_nyc_311,
    transform_weather,
    write_staging_parquet,
)


def test_transform_nyc_311_cleans_deduplicates_and_normalizes() -> None:
    """Verify cleaning, deduplication by latest update, and borough normalization."""
    records: list[dict[str, Any]] = [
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
            "resolution_action_updated_date": "2025-11-15T14:00:00.000",
            "agency": "nypd",
            "agency_name": "NYPD",
            "complaint_type": "Noise - Residential",
            "borough": "  manhattan ",
            "status": "closed",
            "latitude": "40.75",
            "longitude": "-73.98",
        },
        {
            "unique_key": None,
            "created_date": "2025-11-15T12:00:00.000",
        },
    ]

    df = transform_nyc_311(records, partition_date=date(2025, 11, 15))

    assert list(df.columns) == NYC_311_COLUMNS
    assert len(df) == 1
    assert df.loc[0, "unique_key"] == "1001"
    assert df.loc[0, "borough"] == "MANHATTAN"
    assert df.loc[0, "status"] == "Closed"
    assert df.loc[0, "agency"] == "NYPD"
    assert df.loc[0, "partition_date"] == date(2025, 11, 15)


def test_transform_nyc_311_empty_preserves_schema() -> None:
    """Verify empty API window produces a zero-row DataFrame with full schema."""
    df = transform_nyc_311([], partition_date=date(2025, 11, 15))
    assert df.empty
    assert list(df.columns) == NYC_311_COLUMNS


def test_transform_weather_flattens_and_writes_parquet(tmp_path: Path) -> None:
    """Verify weather normalization and round-trip Parquet persistence."""
    payloads: list[dict[str, Any]] = [
        {
            "borough": "MANHATTAN",
            "payload": {
                "hourly": {
                    "time": ["2025-11-15T00:00", "2025-11-15T01:00"],
                    "temperature_2m": [11.2, 10.8],
                    "precipitation": [0.0, 0.4],
                    "wind_speed_kmh": [14.5, 16.0],
                    "wind_speed_10m": [14.5, 16.0],
                    "weather_code": [1, 61],
                }
            },
        }
    ]

    df = transform_weather(payloads, partition_date=date(2025, 11, 15))
    assert list(df.columns) == WEATHER_COLUMNS
    assert len(df) == 2

    out_path = write_staging_parquet(df, tmp_path / "weather" / "hourly.parquet")
    assert out_path.exists()

    loaded = pd.read_parquet(out_path)
    assert len(loaded) == 2
    assert list(loaded.columns) == WEATHER_COLUMNS
