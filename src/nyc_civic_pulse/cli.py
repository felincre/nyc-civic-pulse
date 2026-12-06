"""Command-line entrypoint for daily incremental extraction, staging, and raw loading."""

from __future__ import annotations

import argparse
import logging
from datetime import date
from pathlib import Path
from typing import Literal

from nyc_civic_pulse.config import (
    Settings,
    WarehouseSettings,
    load_settings,
    load_warehouse_settings,
)
from nyc_civic_pulse.extract import extract_hourly_weather, extract_nyc_311_requests
from nyc_civic_pulse.load import load_nyc_311_parquet, load_weather_parquet
from nyc_civic_pulse.transform import (
    transform_nyc_311,
    transform_weather,
    write_staging_parquet,
)
from nyc_civic_pulse.transform_polars import (
    transform_nyc_311_polars,
    transform_weather_polars,
    write_staging_parquet_polars,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


def run_daily_extract_transform(
    target_date: date,
    settings: Settings | None = None,
    engine: Literal["pandas", "polars"] = "pandas",
) -> tuple[Path, Path]:
    """Run incremental extraction and Parquet staging for a single logical date.

    Args:
        target_date: Logical UTC date (`YYYY-MM-DD`) to extract and stage.
        settings: Optional preloaded Settings; defaults to `load_settings()`.
        engine: In-memory DataFrame engine (`"pandas"` or `"polars"`).

    Returns:
        Tuple of `(nyc_311_parquet_path, weather_parquet_path)`.
    """
    cfg = settings or load_settings()
    date_str = target_date.isoformat()
    out_311 = cfg.staging_dir / "nyc_311" / f"dt={date_str}" / "requests.parquet"
    out_weather = cfg.staging_dir / "weather" / f"dt={date_str}" / "hourly.parquet"

    raw_311 = extract_nyc_311_requests(target_date, cfg)
    if engine == "polars":
        pl_311 = transform_nyc_311_polars(raw_311, partition_date=target_date)
        path_311 = write_staging_parquet_polars(pl_311, out_311)
        rows_311 = pl_311.height
    else:
        df_311 = transform_nyc_311(raw_311, partition_date=target_date)
        path_311 = write_staging_parquet(df_311, out_311)
        rows_311 = len(df_311)
    logger.info("Staged %d NYC 311 rows to %s (engine=%s).", rows_311, path_311, engine)

    raw_weather = extract_hourly_weather(target_date, cfg)
    if engine == "polars":
        pl_weather = transform_weather_polars(raw_weather, partition_date=target_date)
        path_weather = write_staging_parquet_polars(pl_weather, out_weather)
        rows_weather = pl_weather.height
    else:
        df_weather = transform_weather(raw_weather, partition_date=target_date)
        path_weather = write_staging_parquet(df_weather, out_weather)
        rows_weather = len(df_weather)
    logger.info("Staged %d weather rows to %s (engine=%s).", rows_weather, path_weather, engine)

    return path_311, path_weather


def run_daily_load(
    target_date: date,
    path_311: Path,
    path_weather: Path,
    warehouse_settings: WarehouseSettings | None = None,
) -> tuple[int, int]:
    """Load staged daily Parquet files into the Data Warehouse `raw` schema.

    Args:
        target_date: Logical UTC date of the partition to load.
        path_311: Path to staged `requests.parquet`.
        path_weather: Path to staged `hourly.parquet`.
        warehouse_settings: Optional WarehouseSettings; defaults to env config.

    Returns:
        Tuple of `(loaded_311_rows, loaded_weather_rows)`.
    """
    wh_cfg = warehouse_settings or load_warehouse_settings()
    loaded_311 = load_nyc_311_parquet(path_311, target_date, settings=wh_cfg)
    loaded_weather = load_weather_parquet(path_weather, target_date, settings=wh_cfg)
    return loaded_311, loaded_weather


def main() -> None:
    """Parse CLI arguments and run extraction, staging, and optional raw loading."""
    parser = argparse.ArgumentParser(
        description="Extract NYC 311 and Open-Meteo data into Parquet staging and raw warehouse."
    )
    parser.add_argument(
        "--date",
        required=True,
        type=date.fromisoformat,
        help="Logical UTC date to process (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--load",
        action="store_true",
        help="Also load staged Parquet files into the warehouse raw schema.",
    )
    parser.add_argument(
        "--load-only",
        action="store_true",
        help="Skip API extraction and load existing staged Parquet files for --date.",
    )
    parser.add_argument(
        "--engine",
        choices=("pandas", "polars"),
        default="pandas",
        help="DataFrame transformation engine (default: pandas).",
    )
    args = parser.parse_args()
    cfg = load_settings()
    date_str = args.date.isoformat()

    if args.load_only:
        path_311 = cfg.staging_dir / "nyc_311" / f"dt={date_str}" / "requests.parquet"
        path_weather = cfg.staging_dir / "weather" / f"dt={date_str}" / "hourly.parquet"
        run_daily_load(args.date, path_311, path_weather)
        return

    path_311, path_weather = run_daily_extract_transform(
        args.date,
        settings=cfg,
        engine=args.engine,
    )
    if args.load:
        run_daily_load(args.date, path_311, path_weather)


if __name__ == "__main__":
    main()
