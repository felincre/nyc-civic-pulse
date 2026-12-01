"""Application configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

NYC_311_ENDPOINT: str = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
OPEN_METEO_ARCHIVE_ENDPOINT: str = "https://archive-api.open-meteo.com/v1/archive"

BOROUGH_COORDINATES: dict[str, tuple[float, float]] = {
    "MANHATTAN": (40.7831, -73.9712),
    "BROOKLYN": (40.6782, -73.9442),
    "QUEENS": (40.7282, -73.7949),
    "BRONX": (40.8448, -73.8648),
    "STATEN ISLAND": (40.5795, -74.1502),
}


@dataclass(frozen=True)
class Settings:
    """Immutable runtime settings resolved from environment variables."""

    staging_dir: Path
    nyc_app_token: str
    api_timeout_seconds: float
    api_max_retries: int
    api_retry_base_delay: float
    nyc_page_limit: int


def load_settings() -> Settings:
    """Load pipeline settings from `.env` (if present) and environment variables.

    Returns:
        Populated immutable Settings instance.
    """
    load_dotenv(override=False)
    return Settings(
        staging_dir=Path(os.getenv("STAGING_DIR", "./data/staging")),
        nyc_app_token=os.getenv("NYC_APP_TOKEN", "").strip(),
        api_timeout_seconds=float(os.getenv("API_TIMEOUT_SECONDS", "15.0")),
        api_max_retries=int(os.getenv("API_MAX_RETRIES", "3")),
        api_retry_base_delay=float(os.getenv("API_RETRY_BASE_DELAY", "1.0")),
        nyc_page_limit=int(os.getenv("NYC_PAGE_LIMIT", "5000")),
    )
