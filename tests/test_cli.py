"""Unit tests for CLI orchestration and environment settings loaders."""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from nyc_civic_pulse.cli import main, run_daily_extract_transform, run_daily_load
from nyc_civic_pulse.config import (
    Settings,
    WarehouseSettings,
    load_settings,
    load_warehouse_settings,
)


def test_load_settings_reads_environment_overrides(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify load_settings and load_warehouse_settings parse environment variables."""
    monkeypatch.setenv("STAGING_DIR", str(tmp_path / "custom_staging"))
    monkeypatch.setenv("NYC_APP_TOKEN", "demo-token")
    monkeypatch.setenv("API_TIMEOUT_SECONDS", "25.5")
    monkeypatch.setenv("WAREHOUSE_TYPE", "redshift")
    monkeypatch.setenv("WAREHOUSE_HOST", "rs.example.internal")
    monkeypatch.setenv("WAREHOUSE_PORT", "5439")

    settings = load_settings()
    wh = load_warehouse_settings()

    assert settings.staging_dir == tmp_path / "custom_staging"
    assert settings.nyc_app_token == "demo-token"
    assert settings.api_timeout_seconds == 25.5
    assert wh.warehouse_type == "redshift"
    assert wh.host == "rs.example.internal"
    assert wh.port == 5439


def test_run_daily_extract_transform_writes_both_parquets(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify daily extract-transform orchestrates both sources into partitioned Parquets."""
    settings = Settings(
        staging_dir=tmp_path / "staging",
        nyc_app_token="",
        api_timeout_seconds=5.0,
        api_max_retries=2,
        api_retry_base_delay=0.0,
        nyc_page_limit=100,
    )

    monkeypatch.setattr(
        "nyc_civic_pulse.cli.extract_nyc_311_requests",
        lambda d, s: [
            {
                "unique_key": "9001",
                "created_date": "2025-11-15T12:00:00.000",
                "agency": "NYPD",
                "borough": "QUEENS",
                "status": "Open",
            }
        ],
    )
    monkeypatch.setattr(
        "nyc_civic_pulse.cli.extract_hourly_weather",
        lambda d, s: [
            {
                "borough": "QUEENS",
                "payload": {
                    "hourly": {
                        "time": ["2025-11-15T12:00"],
                        "temperature_2m": [14.0],
                        "precipitation": [0.0],
                        "wind_speed_10m": [10.0],
                        "weather_code": [1],
                    }
                },
            }
        ],
    )

    path_311, path_weather = run_daily_extract_transform(date(2025, 11, 15), settings=settings)

    assert path_311.exists()
    assert path_weather.exists()
    assert "dt=2025-11-15" in str(path_311)
    assert "dt=2025-11-15" in str(path_weather)


def test_run_daily_load_delegates_to_raw_loaders(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify run_daily_load invokes both Parquet loaders and returns row counts."""
    wh = WarehouseSettings("postgres", "localhost", 5433, "civic_dw", "u", "p")
    monkeypatch.setattr("nyc_civic_pulse.cli.load_nyc_311_parquet", lambda p, d, settings: 10)
    monkeypatch.setattr("nyc_civic_pulse.cli.load_weather_parquet", lambda p, d, settings: 24)

    counts = run_daily_load(
        date(2025, 11, 15),
        tmp_path / "requests.parquet",
        tmp_path / "hourly.parquet",
        warehouse_settings=wh,
    )
    assert counts == (10, 24)


def test_cli_main_supports_load_and_load_only_flags(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify CLI flag routing for both `--load` and `--load-only` modes."""
    calls: list[str] = []
    settings = Settings(tmp_path / "staging", "", 5.0, 2, 0.0, 100)
    monkeypatch.setattr("nyc_civic_pulse.cli.load_settings", lambda: settings)

    def fake_extract(d: date, settings: Any = None, engine: Any = "pandas") -> tuple[Path, Path]:
        calls.append(f"extract:{d.isoformat()}")
        return tmp_path / "a.parquet", tmp_path / "b.parquet"

    def fake_load(d: date, p1: Path, p2: Path, warehouse_settings: Any = None) -> tuple[int, int]:
        calls.append(f"load:{d.isoformat()}")
        return 1, 1

    monkeypatch.setattr("nyc_civic_pulse.cli.run_daily_extract_transform", fake_extract)
    monkeypatch.setattr("nyc_civic_pulse.cli.run_daily_load", fake_load)

    monkeypatch.setattr(sys, "argv", ["nyc-civic-pulse", "--date", "2025-11-15", "--load"])
    main()

    monkeypatch.setattr(sys, "argv", ["nyc-civic-pulse", "--date", "2025-11-15", "--load-only"])
    main()

    assert calls == [
        "extract:2025-11-15",
        "load:2025-11-15",
        "load:2025-11-15",
    ]
