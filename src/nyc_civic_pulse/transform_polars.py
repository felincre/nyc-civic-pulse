"""Polars normalization and Parquet staging writers with strict pandas schema parity."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import polars as pl

from nyc_civic_pulse.transform import NYC_311_COLUMNS, WEATHER_COLUMNS

_RAW_311_SOURCE_COLUMNS: tuple[str, ...] = (
    "unique_key",
    "created_date",
    "closed_date",
    "resolution_action_updated_date",
    "agency",
    "agency_name",
    "complaint_type",
    "descriptor",
    "borough",
    "incident_zip",
    "status",
    "latitude",
    "longitude",
)

NYC_311_POLARS_SCHEMA: dict[str, pl.DataType] = {
    "unique_key": pl.String(),
    "created_at": pl.Datetime("us", "UTC"),
    "closed_at": pl.Datetime("us", "UTC"),
    "updated_at": pl.Datetime("us", "UTC"),
    "agency": pl.String(),
    "agency_name": pl.String(),
    "complaint_type": pl.String(),
    "descriptor": pl.String(),
    "borough": pl.String(),
    "incident_zip": pl.String(),
    "status": pl.String(),
    "latitude": pl.Float64(),
    "longitude": pl.Float64(),
    "partition_date": pl.Date(),
}

WEATHER_POLARS_SCHEMA: dict[str, pl.DataType] = {
    "borough": pl.String(),
    "observed_at": pl.Datetime("us", "UTC"),
    "temperature_c": pl.Float64(),
    "precipitation_mm": pl.Float64(),
    "wind_speed_kmh": pl.Float64(),
    "weather_code": pl.Int64(),
    "partition_date": pl.Date(),
}


def _empty_nyc_311_polars_df() -> pl.DataFrame:
    """Return an empty NYC 311 Polars DataFrame with the canonical staging schema."""
    return pl.DataFrame(schema=NYC_311_POLARS_SCHEMA)


def _empty_weather_polars_df() -> pl.DataFrame:
    """Return an empty weather Polars DataFrame with the canonical staging schema."""
    return pl.DataFrame(schema=WEATHER_POLARS_SCHEMA)


def _normalize_text_expr(col_name: str, default: str = "UNKNOWN") -> pl.Expr:
    """Build a Polars expression that trims whitespace and replaces empty/null text."""
    trimmed = pl.col(col_name).cast(pl.String, strict=False).str.strip_chars()
    return (
        pl.when(trimmed.is_null() | (trimmed == ""))
        .then(pl.lit(default, dtype=pl.String))
        .otherwise(trimmed)
    )


def _parse_utc_timestamp_expr(col_name: str) -> pl.Expr:
    """Parse naive or ISO-8601 tz-aware timestamp strings into `Datetime('us', 'UTC')`."""
    cleaned = pl.col(col_name).cast(pl.String, strict=False).str.strip_chars()
    return pl.coalesce(
        cleaned.str.to_datetime(
            "%Y-%m-%dT%H:%M:%S%.f", time_unit="us", time_zone="UTC", strict=False
        ),
        cleaned.str.to_datetime("%+", time_unit="us", time_zone="UTC", strict=False),
        cleaned.str.to_datetime(
            "%Y-%m-%d %H:%M:%S%.f", time_unit="us", time_zone="UTC", strict=False
        ),
        cleaned.str.to_datetime("%Y-%m-%dT%H:%M", time_unit="us", time_zone="UTC", strict=False),
    )


def transform_nyc_311_polars(records: list[dict[str, Any]], partition_date: date) -> pl.DataFrame:
    """Normalize raw NYC 311 JSON records into a typed Polars staging DataFrame.

    Produces exact row-for-row, column-order, and Arrow-type parity with
    `nyc_civic_pulse.transform.transform_nyc_311`.

    Args:
        records: Raw JSON dictionaries returned by the SODA API.
        partition_date: Logical partition date for the ingestion window.

    Returns:
        Cleaned and deduplicated Polars DataFrame conforming to `NYC_311_COLUMNS`.
    """
    if not records:
        return _empty_nyc_311_polars_df()

    raw_schema = {col: pl.String for col in _RAW_311_SOURCE_COLUMNS}
    raw_df = pl.from_dicts(records, schema=raw_schema, strict=False)
    raw_df = raw_df.filter(
        pl.col("unique_key").is_not_null() & pl.col("created_date").is_not_null()
    )
    if raw_df.is_empty():
        return _empty_nyc_311_polars_df()

    created_expr = _parse_utc_timestamp_expr("created_date")
    closed_expr = _parse_utc_timestamp_expr("closed_date")
    updated_expr = pl.coalesce(
        _parse_utc_timestamp_expr("resolution_action_updated_date"), created_expr
    )
    borough_upper = _normalize_text_expr("borough").str.to_uppercase()
    borough_expr = (
        pl.when(borough_upper == "UNSPECIFIED")
        .then(pl.lit("UNKNOWN", dtype=pl.String))
        .otherwise(borough_upper)
    )

    df = (
        raw_df.select(
            pl.col("unique_key").str.strip_chars().alias("unique_key"),
            created_expr.alias("created_at"),
            closed_expr.alias("closed_at"),
            updated_expr.alias("updated_at"),
            _normalize_text_expr("agency").str.to_uppercase().alias("agency"),
            _normalize_text_expr("agency_name").alias("agency_name"),
            _normalize_text_expr("complaint_type").alias("complaint_type"),
            _normalize_text_expr("descriptor", default="NONE").alias("descriptor"),
            borough_expr.alias("borough"),
            _normalize_text_expr("incident_zip", default="00000").alias("incident_zip"),
            _normalize_text_expr("status").str.to_titlecase().alias("status"),
            pl.col("latitude").str.strip_chars().cast(pl.Float64, strict=False).alias("latitude"),
            pl.col("longitude").str.strip_chars().cast(pl.Float64, strict=False).alias("longitude"),
            pl.lit(partition_date, dtype=pl.Date).alias("partition_date"),
        )
        .filter(pl.col("created_at").is_not_null())
        .sort(["unique_key", "updated_at"], maintain_order=True)
        .unique(subset=["unique_key"], keep="last", maintain_order=True)
        .select(NYC_311_COLUMNS)
    )
    return df


def transform_weather_polars(payloads: list[dict[str, Any]], partition_date: date) -> pl.DataFrame:
    """Flatten borough-tagged Open-Meteo payloads into an hourly Polars DataFrame.

    Args:
        payloads: List of dicts with keys `"borough"` and `"payload"`.
        partition_date: Logical partition date for the ingestion window.

    Returns:
        Cleaned Polars DataFrame conforming to `WEATHER_COLUMNS`.
    """
    frames: list[pl.DataFrame] = []
    for item in payloads:
        borough = str(item.get("borough", "UNKNOWN")).strip().upper()
        hourly = (item.get("payload") or {}).get("hourly") or {}
        times = hourly.get("time") or []
        if not times:
            continue

        n_rows = len(times)
        frame = pl.DataFrame(
            {
                "borough": [borough] * n_rows,
                "observed_raw": [str(t) if t is not None else None for t in times],
                "temperature_c": hourly.get("temperature_2m") or [None] * n_rows,
                "precipitation_mm": hourly.get("precipitation") or [None] * n_rows,
                "wind_speed_kmh": hourly.get("wind_speed_10m") or [None] * n_rows,
                "weather_code": hourly.get("weather_code") or [None] * n_rows,
            },
            strict=False,
        ).select(
            pl.col("borough").cast(pl.String),
            _parse_utc_timestamp_expr("observed_raw").alias("observed_at"),
            pl.col("temperature_c").cast(pl.Float64, strict=False),
            pl.col("precipitation_mm").cast(pl.Float64, strict=False),
            pl.col("wind_speed_kmh").cast(pl.Float64, strict=False),
            pl.col("weather_code").cast(pl.Int64, strict=False).fill_null(0),
            pl.lit(partition_date, dtype=pl.Date).alias("partition_date"),
        )
        frames.append(frame)

    if not frames:
        return _empty_weather_polars_df()

    df = (
        pl.concat(frames, how="vertical")
        .filter(pl.col("observed_at").is_not_null())
        .unique(subset=["borough", "observed_at"], keep="last", maintain_order=True)
        .select(WEATHER_COLUMNS)
    )
    return df


def write_staging_parquet_polars(df: pl.DataFrame, output_path: Path) -> Path:
    """Persist a Polars staging DataFrame as Parquet using Polars' native Rust writer.

    Args:
        df: Normalized Polars DataFrame to persist.
        output_path: Destination `.parquet` file path.

    Returns:
        The resolved destination path.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(output_path)
    return output_path
