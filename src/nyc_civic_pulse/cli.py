"""Command-line entrypoint for daily incremental extraction and Parquet staging."""

from __future__ import annotations

import argparse
import logging
from datetime import date
from pathlib import Path

from nyc_civic_pulse.config import Settings, load_settings
from nyc_civic_pulse.extract import extract_hourly_weather, extract_nyc_311_requests
from nyc_civic_pulse.transform import (
    transform_nyc_311,
    transform_weather,
    write_staging_parquet,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


def run_daily_extract_transform(
    target_date: date,
    settings: Settings | None = None,
) -> tuple[Path, Path]:
    """Run incremental extraction and Parquet staging for a single logical date.

    Args:
        target_date: Logical UTC date (`YYYY-MM-DD`) to extract and stage.
        settings: Optional preloaded Settings; defaults to `load_settings()`.

    Returns:
        Tuple of `(nyc_311_parquet_path, weather_parquet_path)`.
    """
    cfg = settings or load_settings()
    date_str = target_date.isoformat()

    raw_311 = extract_nyc_311_requests(target_date, cfg)
    df_311 = transform_nyc_311(raw_311, partition_date=target_date)
    path_311 = write_staging_parquet(
        df_311,
        cfg.staging_dir / "nyc_311" / f"dt={date_str}" / "requests.parquet",
    )
    logger.info("Staged %d NYC 311 rows to %s.", len(df_311), path_311)

    raw_weather = extract_hourly_weather(target_date, cfg)
    df_weather = transform_weather(raw_weather, partition_date=target_date)
    path_weather = write_staging_parquet(
        df_weather,
        cfg.staging_dir / "weather" / f"dt={date_str}" / "hourly.parquet",
    )
    logger.info("Staged %d weather rows to %s.", len(df_weather), path_weather)

    return path_311, path_weather


def main() -> None:
    """Parse CLI arguments and run the daily extract-transform pipeline."""
    parser = argparse.ArgumentParser(
        description="Extract NYC 311 and Open-Meteo data for a given date into Parquet staging."
    )
    parser.add_argument(
        "--date",
        required=True,
        type=date.fromisoformat,
        help="Logical UTC date to process (YYYY-MM-DD).",
    )
    args = parser.parse_args()
    run_daily_extract_transform(args.date)


if __name__ == "__main__":
    main()
