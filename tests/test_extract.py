"""Unit tests for retry decorator and incremental API extractors."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import pytest

from nyc_civic_pulse.config import BOROUGH_COORDINATES, Settings
from nyc_civic_pulse.decorators import RetryableRequestError, retry_with_backoff
from nyc_civic_pulse.extract import extract_hourly_weather, extract_nyc_311_requests


@pytest.fixture
def test_settings(tmp_path: Path) -> Settings:
    """Provide deterministic test settings without reading host environment."""
    return Settings(
        staging_dir=tmp_path / "staging",
        nyc_app_token="",
        api_timeout_seconds=5.0,
        api_max_retries=3,
        api_retry_base_delay=0.0,
        nyc_page_limit=2,
    )


def test_retry_with_backoff_recovers_after_transient_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify decorator retries transient errors and returns on eventual success."""
    monkeypatch.setattr("nyc_civic_pulse.decorators.time.sleep", lambda _: None)
    attempts = {"count": 0}

    @retry_with_backoff(max_retries=3, base_delay=0.1)
    def flaky_call() -> str:
        attempts["count"] += 1
        if attempts["count"] < 2:
            raise RetryableRequestError("HTTP 503")
        return "ok"

    assert flaky_call() == "ok"
    assert attempts["count"] == 2


def test_retry_with_backoff_raises_when_exhausted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify decorator raises RetryableRequestError once max_retries is reached."""
    monkeypatch.setattr("nyc_civic_pulse.decorators.time.sleep", lambda _: None)

    @retry_with_backoff(max_retries=2, base_delay=0.1)
    def always_fails() -> None:
        raise RetryableRequestError("HTTP 429")

    with pytest.raises(RetryableRequestError, match="failed after 2 attempts"):
        always_fails()


def test_extract_nyc_311_requests_paginates_and_filters_window(
    monkeypatch: pytest.MonkeyPatch,
    test_settings: Settings,
) -> None:
    """Verify SODA pagination stops on partial page and passes logical date window."""
    monkeypatch.setattr("nyc_civic_pulse.extract.time.sleep", lambda _: None)
    captured_params: list[dict[str, Any]] = []

    def fake_get_json(**kwargs: Any) -> list[dict[str, Any]]:
        params = kwargs["params"]
        captured_params.append(params)
        if params["$offset"] == 0:
            return [{"unique_key": "1"}, {"unique_key": "2"}]
        return [{"unique_key": "3"}]

    monkeypatch.setattr("nyc_civic_pulse.extract._get_json", fake_get_json)
    rows = extract_nyc_311_requests(date(2025, 11, 15), test_settings)

    assert [r["unique_key"] for r in rows] == ["1", "2", "3"]
    assert len(captured_params) == 2
    assert "2025-11-15T00:00:00" in captured_params[0]["$where"]
    assert "2025-11-16T00:00:00" in captured_params[0]["$where"]


def test_extract_hourly_weather_fetches_all_boroughs(
    monkeypatch: pytest.MonkeyPatch,
    test_settings: Settings,
) -> None:
    """Verify weather extractor queries Open-Meteo once per NYC borough."""

    def fake_get_json(**kwargs: Any) -> dict[str, Any]:
        return {"hourly": {"time": ["2025-11-15T00:00"], "temperature_2m": [12.5]}}

    monkeypatch.setattr("nyc_civic_pulse.extract._get_json", fake_get_json)
    payloads = extract_hourly_weather(date(2025, 11, 15), test_settings)

    assert len(payloads) == len(BOROUGH_COORDINATES)
    assert {item["borough"] for item in payloads} == set(BOROUGH_COORDINATES.keys())
