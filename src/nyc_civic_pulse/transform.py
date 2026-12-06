"""Pandas normalization and Parquet staging writers for NYC 311 and weather data."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd

NYC_311_COLUMNS: list[str] = [
    "unique_key",
    "created_at",
    "closed_at",
    "updated_at",
    "agency",
    "agency_name",
    "complaint_type",
    "descriptor",
    "borough",
    "incident_zip",
    "status",
    "latitude",
    "longitude",
    "partition_date",
]

WEATHER_COLUMNS: list[str] = [
    "borough",
    "observed_at",
    "temperature_c",
    "precipitation_mm",
    "wind_speed_kmh",
    "weather_code",
    "partition_date",
]


def _empty_nyc_311_df() -> pd.DataFrame:
    """Return an empty NYC 311 DataFrame with the canonical staging schema."""
    return pd.DataFrame(
        {
            "unique_key": pd.Series(dtype="string"),
            "created_at": pd.Series(dtype="datetime64[us, UTC]"),
            "closed_at": pd.Series(dtype="datetime64[us, UTC]"),
            "updated_at": pd.Series(dtype="datetime64[us, UTC]"),
            "agency": pd.Series(dtype="string"),
            "agency_name": pd.Series(dtype="string"),
            "complaint_type": pd.Series(dtype="string"),
            "descriptor": pd.Series(dtype="string"),
            "borough": pd.Series(dtype="string"),
            "incident_zip": pd.Series(dtype="string"),
            "status": pd.Series(dtype="string"),
            "latitude": pd.Series(dtype="float64"),
            "longitude": pd.Series(dtype="float64"),
            "partition_date": pd.Series(dtype="object"),
        }
    )


def _empty_weather_df() -> pd.DataFrame:
    """Return an empty weather DataFrame with the canonical staging schema."""
    return pd.DataFrame(
        {
            "borough": pd.Series(dtype="string"),
            "observed_at": pd.Series(dtype="datetime64[us, UTC]"),
            "temperature_c": pd.Series(dtype="float64"),
            "precipitation_mm": pd.Series(dtype="float64"),
            "wind_speed_kmh": pd.Series(dtype="float64"),
            "weather_code": pd.Series(dtype="int64"),
            "partition_date": pd.Series(dtype="object"),
        }
    )


def _normalize_text(series: pd.Series, default: str = "UNKNOWN") -> pd.Series:
    """Trim whitespace and replace missing or empty strings with a default."""
    cleaned = series.astype("string").str.strip()
    return cleaned.fillna(default).replace("", default)


def transform_nyc_311(records: list[dict[str, Any]], partition_date: date) -> pd.DataFrame:
    """Normalize raw NYC 311 JSON records into a typed staging DataFrame.

    Args:
        records: Raw JSON dictionaries returned by the SODA API.
        partition_date: Logical partition date for the ingestion window.

    Returns:
        Cleaned and deduplicated DataFrame conforming to `NYC_311_COLUMNS`.
    """
    if not records:
        return _empty_nyc_311_df()

    raw_df = pd.DataFrame.from_records(records)
    for col in (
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
    ):
        if col not in raw_df.columns:
            raw_df[col] = pd.NA

    raw_df = raw_df.dropna(subset=["unique_key", "created_date"]).copy()
    if raw_df.empty:
        return _empty_nyc_311_df()

    created_at = pd.to_datetime(raw_df["created_date"], format="ISO8601", utc=True, errors="coerce")
    closed_at = pd.to_datetime(raw_df["closed_date"], format="ISO8601", utc=True, errors="coerce")
    updated_at = pd.to_datetime(
        raw_df["resolution_action_updated_date"], format="ISO8601", utc=True, errors="coerce"
    ).fillna(created_at)

    borough_clean = _normalize_text(raw_df["borough"]).str.upper()
    borough_clean = borough_clean.replace("UNSPECIFIED", "UNKNOWN")

    df = pd.DataFrame(
        {
            "unique_key": raw_df["unique_key"].astype("string").str.strip(),
            "created_at": created_at.dt.as_unit("us"),
            "closed_at": closed_at.dt.as_unit("us"),
            "updated_at": updated_at.dt.as_unit("us"),
            "agency": _normalize_text(raw_df["agency"]).str.upper(),
            "agency_name": _normalize_text(raw_df["agency_name"]),
            "complaint_type": _normalize_text(raw_df["complaint_type"]),
            "descriptor": _normalize_text(raw_df["descriptor"], default="NONE"),
            "borough": borough_clean,
            "incident_zip": _normalize_text(raw_df["incident_zip"], default="00000"),
            "status": _normalize_text(raw_df["status"]).str.title(),
            "latitude": pd.to_numeric(raw_df["latitude"], errors="coerce").astype("float64"),
            "longitude": pd.to_numeric(raw_df["longitude"], errors="coerce").astype("float64"),
            "partition_date": partition_date,
        }
    )

    df = df.dropna(subset=["created_at"])
    df = df.sort_values(by=["unique_key", "updated_at"], kind="mergesort")
    df = df.drop_duplicates(subset=["unique_key"], keep="last").reset_index(drop=True)
    return df[NYC_311_COLUMNS]


def transform_weather(payloads: list[dict[str, Any]], partition_date: date) -> pd.DataFrame:
    """Flatten borough-tagged Open-Meteo payloads into an hourly DataFrame.

    Args:
        payloads: List of dicts with keys `"borough"` and `"payload"`.
        partition_date: Logical partition date for the ingestion window.

    Returns:
        Cleaned DataFrame conforming to `WEATHER_COLUMNS`.
    """
    frames: list[pd.DataFrame] = []
    for item in payloads:
        borough = str(item.get("borough", "UNKNOWN")).strip().upper()
        hourly = (item.get("payload") or {}).get("hourly") or {}
        times = hourly.get("time") or []
        if not times:
            continue

        frame = pd.DataFrame(
            {
                "borough": pd.Series([borough] * len(times), dtype="string"),
                "observed_at": pd.to_datetime(
                    times, format="ISO8601", utc=True, errors="coerce"
                ).as_unit("us"),
                "temperature_c": pd.to_numeric(
                    pd.Series(hourly.get("temperature_2m") or []), errors="coerce"
                ).astype("float64"),
                "precipitation_mm": pd.to_numeric(
                    pd.Series(hourly.get("precipitation") or []), errors="coerce"
                ).astype("float64"),
                "wind_speed_kmh": pd.to_numeric(
                    pd.Series(hourly.get("wind_speed_10m") or []), errors="coerce"
                ).astype("float64"),
                "weather_code": (
                    pd.to_numeric(pd.Series(hourly.get("weather_code") or []), errors="coerce")
                    .fillna(0)
                    .astype("int64")
                ),
                "partition_date": partition_date,
            }
        )
        frames.append(frame)

    if not frames:
        return _empty_weather_df()

    df = pd.concat(frames, ignore_index=True)
    df = df.dropna(subset=["observed_at"])
    df = df.drop_duplicates(subset=["borough", "observed_at"], keep="last").reset_index(drop=True)
    return df[WEATHER_COLUMNS]


def write_staging_parquet(df: pd.DataFrame, output_path: Path) -> Path:
    """Persist a staging DataFrame as a Parquet file, creating parent folders.

    Args:
        df: Normalized DataFrame to persist.
        output_path: Destination `.parquet` file path.

    Returns:
        The resolved destination path.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(output_path, engine="pyarrow", index=False)
    return output_path
