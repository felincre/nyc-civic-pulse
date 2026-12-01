"""Incremental HTTP extractors for NYC 311 and Open-Meteo Archive APIs."""

from __future__ import annotations

import logging
import time
from datetime import date, timedelta
from typing import Any

import requests

from nyc_civic_pulse.config import (
    BOROUGH_COORDINATES,
    NYC_311_ENDPOINT,
    OPEN_METEO_ARCHIVE_ENDPOINT,
    Settings,
)
from nyc_civic_pulse.decorators import RetryableRequestError, retry_with_backoff

logger = logging.getLogger(__name__)

RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})


def _get_json(
    url: str,
    params: dict[str, str | int | float],
    headers: dict[str, str] | None,
    timeout: float,
    max_retries: int,
    base_delay: float,
) -> Any:
    """Execute a GET request with exponential backoff on transient errors.

    Args:
        url: Target HTTP endpoint.
        params: Query string parameters.
        headers: Optional HTTP headers.
        timeout: Request timeout in seconds.
        max_retries: Maximum retry attempts for transient failures.
        base_delay: Base delay in seconds for exponential backoff.

    Returns:
        Decoded JSON payload.

    Raises:
        RetryableRequestError: When all retry attempts are exhausted.
        requests.HTTPError: On non-retryable 4xx HTTP status codes.
    """

    @retry_with_backoff(
        max_retries=max_retries,
        base_delay=base_delay,
        exceptions=(RetryableRequestError, requests.RequestException),
    )
    def _request() -> Any:
        response = requests.get(url, params=params, headers=headers, timeout=timeout)
        if response.status_code == 200:
            return response.json()
        if response.status_code in RETRYABLE_STATUS_CODES:
            raise RetryableRequestError(f"HTTP {response.status_code} from {url}")
        response.raise_for_status()
        return None

    return _request()


def extract_nyc_311_requests(target_date: date, settings: Settings) -> list[dict[str, Any]]:
    """Extract NYC 311 service requests created or updated on `target_date`.

    Args:
        target_date: Logical UTC date representing the 24h extraction window.
        settings: Runtime settings with timeouts, retries, and optional app token.

    Returns:
        List of raw NYC 311 JSON records for the requested window.
    """
    next_date = target_date + timedelta(days=1)
    start_iso = f"{target_date.isoformat()}T00:00:00"
    end_iso = f"{next_date.isoformat()}T00:00:00"
    where_clause = (
        f"(created_date >= '{start_iso}' AND created_date < '{end_iso}') OR "
        f"(resolution_action_updated_date >= '{start_iso}' "
        f"AND resolution_action_updated_date < '{end_iso}')"
    )

    headers = {"X-App-Token": settings.nyc_app_token} if settings.nyc_app_token else None
    records: list[dict[str, Any]] = []
    offset = 0
    limit = settings.nyc_page_limit

    while True:
        params: dict[str, str | int | float] = {
            "$where": where_clause,
            "$order": "created_date ASC, unique_key ASC",
            "$limit": limit,
            "$offset": offset,
        }
        page = _get_json(
            url=NYC_311_ENDPOINT,
            params=params,
            headers=headers,
            timeout=settings.api_timeout_seconds,
            max_retries=settings.api_max_retries,
            base_delay=settings.api_retry_base_delay,
        )
        if not isinstance(page, list) or not page:
            break
        records.extend(page)
        logger.info("Fetched %d NYC 311 records (offset=%d).", len(page), offset)
        if len(page) < limit:
            break
        offset += limit
        if not settings.nyc_app_token:
            time.sleep(0.2)

    return records


def extract_hourly_weather(target_date: date, settings: Settings) -> list[dict[str, Any]]:
    """Extract hourly weather telemetry for all five NYC boroughs on `target_date`.

    Args:
        target_date: Logical UTC date for the 24h weather window.
        settings: Runtime settings with timeouts and retry configuration.

    Returns:
        List of borough-tagged Open-Meteo hourly payload dictionaries.
    """
    date_str = target_date.isoformat()
    payloads: list[dict[str, Any]] = []

    for borough, (latitude, longitude) in BOROUGH_COORDINATES.items():
        params: dict[str, str | int | float] = {
            "latitude": latitude,
            "longitude": longitude,
            "start_date": date_str,
            "end_date": date_str,
            "hourly": "temperature_2m,precipitation,wind_speed_10m,weather_code",
            "timezone": "UTC",
        }
        data = _get_json(
            url=OPEN_METEO_ARCHIVE_ENDPOINT,
            params=params,
            headers=None,
            timeout=settings.api_timeout_seconds,
            max_retries=settings.api_max_retries,
            base_delay=settings.api_retry_base_delay,
        )
        if isinstance(data, dict):
            payloads.append({"borough": borough, "payload": data})

    logger.info("Fetched hourly weather for %d boroughs on %s.", len(payloads), date_str)
    return payloads
