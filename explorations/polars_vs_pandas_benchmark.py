"""Reproducible benchmark & compatibility lab comparing pandas vs. Polars in NYC Civic Pulse.

Measures wall-clock latency (median across runs), Python heap peak (`tracemalloc`),
Parquet file size, and downstream database-driver compatibility overhead across three
realistic workload scales:
  - 1x Daily incremental window (~13k rows)
  - 7x Weekly backfill (~92k rows)
  - 30x Monthly backfill (~396k rows)
"""

from __future__ import annotations

import argparse
import gc
import json
import platform
import random
import statistics
import tempfile
import time
import tracemalloc
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import polars as pl
import pyarrow.parquet as pq

from nyc_civic_pulse.transform import (
    transform_nyc_311,
    write_staging_parquet,
)
from nyc_civic_pulse.transform_polars import (
    transform_nyc_311_polars,
    write_staging_parquet_polars,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_STAGING_DIR = REPO_ROOT / "data" / "staging" / "nyc_311"
DEFAULT_OUTPUT_JSON = Path(__file__).resolve().parent / "benchmark_results.json"


def _load_seed_records(
    staging_dir: Path, target_rows: int = 13_221
) -> tuple[list[dict[str, Any]], str]:
    """Build realistic raw SODA-shaped JSON dicts from staged Parquets or deterministic synth data.

    Re-introduces raw SODA quirks: naive/UTC ISO strings, lowercase/padded boroughs,
    ~5% duplicate `unique_key` status updates, and nested `location` metadata dictionaries
    that real SODA responses carry.

    Args:
        staging_dir: Directory containing `dt=YYYY-MM-DD/requests.parquet` partitions.
        target_rows: Approximate base daily row count when synthesizing or sampling.

    Returns:
        Tuple of `(raw_records, source_description)`.
    """
    parquet_files = sorted(staging_dir.glob("dt=*/requests.parquet"))
    rng = random.Random(42)

    if parquet_files:
        frames = [pd.read_parquet(p) for p in parquet_files]
        combined = pd.concat(frames, ignore_index=True)
        if len(combined) > target_rows:
            combined = combined.iloc[:target_rows].copy()
        source_desc = (
            f"real_staged_parquet ({len(combined):,} base rows from {parquet_files[0].parent.name})"
        )
        records: list[dict[str, Any]] = []
        for row in combined.itertuples(index=False):
            created_str = row.created_at.strftime("%Y-%m-%dT%H:%M:%S.000")
            closed_str = (
                row.closed_at.strftime("%Y-%m-%dT%H:%M:%S.000") if pd.notna(row.closed_at) else None
            )
            updated_str = row.updated_at.strftime("%Y-%m-%dT%H:%M:%S.000")
            rec: dict[str, Any] = {
                "unique_key": str(row.unique_key),
                "created_date": created_str,
                "agency": str(row.agency).lower(),
                "agency_name": f" {row.agency_name} ",
                "complaint_type": str(row.complaint_type),
                "descriptor": "" if row.descriptor == "NONE" else str(row.descriptor),
                "borough": "Unspecified"
                if row.borough == "UNKNOWN"
                else f" {str(row.borough).lower()} ",
                "incident_zip": "" if row.incident_zip == "00000" else str(row.incident_zip),
                "status": str(row.status).lower(),
                "latitude": str(row.latitude) if pd.notna(row.latitude) else None,
                "longitude": str(row.longitude) if pd.notna(row.longitude) else None,
                "resolution_action_updated_date": updated_str,
                "location": {"type": "Point", "coordinates": [-73.98, 40.75]},
            }
            if closed_str is not None:
                rec["closed_date"] = closed_str
            records.append(rec)
    else:
        source_desc = f"synthetic_soda_payload ({target_rows:,} base rows)"
        agencies = [
            ("nypd", "NYPD"),
            ("hpd", "HPD"),
            ("dsny", "DSNY"),
            ("dot", "DOT"),
            ("dep", "DEP"),
        ]
        boroughs = [" manhattan ", "brooklyn", "QUEENS", "bronx ", "staten island", "Unspecified"]
        complaints = [
            "Noise - Residential",
            "HEAT/HOT WATER",
            "Illegal Parking",
            "Street Condition",
        ]
        base_ts = datetime(2025, 11, 15, 0, 0, tzinfo=UTC)
        records = []
        for idx in range(target_rows):
            ag_code, ag_name = rng.choice(agencies)
            created_dt = base_ts + timedelta(seconds=rng.randint(0, 86_399))
            is_closed = rng.random() < 0.65
            closed_dt = created_dt + timedelta(minutes=rng.randint(15, 720)) if is_closed else None
            updated_dt = closed_dt or (created_dt + timedelta(minutes=rng.randint(1, 120)))
            rec = {
                "unique_key": str(60_000_000 + idx),
                "created_date": created_dt.strftime("%Y-%m-%dT%H:%M:%S.000"),
                "resolution_action_updated_date": updated_dt.strftime("%Y-%m-%dT%H:%M:%S.000"),
                "agency": ag_code,
                "agency_name": ag_name,
                "complaint_type": rng.choice(complaints),
                "descriptor": "Loud Music/Party" if idx % 3 else "",
                "borough": rng.choice(boroughs),
                "incident_zip": f"100{idx % 90:02d}",
                "status": "closed" if is_closed else "in progress",
                "latitude": f"{40.55 + (idx % 350) * 0.001:.5f}",
                "longitude": f"{-74.15 + (idx % 350) * 0.001:.5f}",
                "location": {"type": "Point", "coordinates": [-73.98, 40.75]},
            }
            if closed_dt is not None:
                rec["closed_date"] = closed_dt.strftime("%Y-%m-%dT%H:%M:%S.000")
            records.append(rec)

    # Inject ~5% earlier-timestamp duplicate updates so deduplication does real work
    dup_count = max(1, len(records) // 20)
    for sample in rng.sample(records, dup_count):
        older = dict(sample)
        older["status"] = "open"
        older.pop("closed_date", None)
        older["resolution_action_updated_date"] = sample["created_date"]
        records.append(older)

    rng.shuffle(records)
    return records, source_desc


def _scale_records(seed_records: list[dict[str, Any]], multiplier: int) -> list[dict[str, Any]]:
    """Replicate `seed_records` `multiplier` times with distinct `unique_key` prefixes."""
    if multiplier == 1:
        return list(seed_records)
    scaled: list[dict[str, Any]] = []
    for batch_idx in range(multiplier):
        prefix = f"B{batch_idx:02d}-"
        for rec in seed_records:
            cloned = dict(rec)
            cloned["unique_key"] = prefix + str(rec["unique_key"])
            scaled.append(cloned)
    return scaled


def _measure_peak_mib(fn: Any) -> tuple[Any, float, float]:
    """Run `fn()` once while capturing elapsed ms and `tracemalloc` peak MiB."""
    gc.collect()
    tracemalloc.start()
    t0 = time.perf_counter()
    result = fn()
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    return result, elapsed_ms, peak_bytes / (1024 * 1024)


def _median_ms(fn: Any, repeats: int) -> float:
    """Run 1 warm-up call followed by `repeats` timed calls and return median milliseconds."""
    fn()
    samples: list[float] = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        fn()
        samples.append((time.perf_counter() - t0) * 1000.0)
    return round(statistics.median(samples), 2)


def _pandas_redshift_tuples(df: pd.DataFrame) -> list[tuple[Any, ...]]:
    """Mirror `load.py` `_load_parquet_redshift` tuple serialization for pandas."""
    return [
        tuple(None if pd.isna(v) else v for v in row)
        for row in df.itertuples(index=False, name=None)
    ]


def benchmark_tier(
    label: str,
    records: list[dict[str, Any]],
    repeats: int,
) -> dict[str, Any]:
    """Benchmark pandas vs. Polars across all pipeline stages for a given record batch.

    Args:
        label: Human-readable scale tier name (e.g., `"1x_daily"`).
        records: Raw SODA-shaped dictionaries to process.
        repeats: Number of timed iterations per stage.

    Returns:
        Dictionary with stage latencies, peak memory, file sizes, and parity assertions.
    """
    target_date = date(2025, 11, 15)

    pd_df, _, pd_peak_mib = _measure_peak_mib(
        lambda: transform_nyc_311(records, partition_date=target_date)
    )
    pl_df, _, pl_peak_mib = _measure_peak_mib(
        lambda: transform_nyc_311_polars(records, partition_date=target_date)
    )

    pd_transform_ms = _median_ms(
        lambda: transform_nyc_311(records, partition_date=target_date),
        repeats=repeats,
    )
    pl_transform_ms = _median_ms(
        lambda: transform_nyc_311_polars(records, partition_date=target_date),
        repeats=repeats,
    )

    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        pd_pq_path = tmp_dir / "pd_requests.parquet"
        pl_pq_path = tmp_dir / "pl_requests.parquet"

        def _pd_parquet_roundtrip() -> pd.DataFrame:
            write_staging_parquet(pd_df, pd_pq_path)
            return pd.read_parquet(pd_pq_path)

        def _pl_parquet_roundtrip() -> pl.DataFrame:
            write_staging_parquet_polars(pl_df, pl_pq_path)
            return pl.read_parquet(pl_pq_path)

        pd_parquet_ms = _median_ms(_pd_parquet_roundtrip, repeats=repeats)
        pl_parquet_ms = _median_ms(_pl_parquet_roundtrip, repeats=repeats)

        pd_pq_kb = round(pd_pq_path.stat().st_size / 1024.0, 1)
        pl_pq_kb = round(pl_pq_path.stat().st_size / 1024.0, 1)

        # Verify downstream compatibility: `pd.read_parquet` reading Polars-written Parquet
        pd_from_pd = pd.read_parquet(pd_pq_path)
        pd_from_pl = pd.read_parquet(pl_pq_path)
        pd.testing.assert_frame_equal(pd_from_pl, pd_from_pd, check_dtype=False)
        arrow_schema_fields = [f"{field.name}:{field.type}" for field in pq.read_schema(pl_pq_path)]

    # Bridge 1: SQLAlchemy (`to_sql`) requires pandas DataFrame unless ADBC/COPY is used
    pl_to_pandas_bridge_ms = _median_ms(lambda: pl_df.to_pandas(), repeats=repeats)
    pl_to_arrow_zero_copy_ms = _median_ms(lambda: pl_df.to_arrow(), repeats=repeats)

    # Bridge 2: Redshift `execute_values` requires Python tuples with native `None`
    pd_psycopg2_tuples_ms = _median_ms(lambda: _pandas_redshift_tuples(pd_df), repeats=repeats)
    pl_psycopg2_tuples_ms = _median_ms(lambda: pl_df.rows(), repeats=repeats)

    pd_tup_sample = _pandas_redshift_tuples(pd_df.head(5))
    pl_tup_sample = pl_df.head(5).rows()
    tuples_null_safe = all(
        (pv is None) == (lv is None)
        for p_row, l_row in zip(pd_tup_sample, pl_tup_sample, strict=True)
        for pv, lv in zip(p_row, l_row, strict=True)
    )

    pd_e2e_postgres_ms = round(pd_transform_ms + pd_parquet_ms, 2)
    pl_e2e_postgres_ms = round(pl_transform_ms + pl_parquet_ms + pl_to_pandas_bridge_ms, 2)

    pd_e2e_redshift_ms = round(pd_transform_ms + pd_parquet_ms + pd_psycopg2_tuples_ms, 2)
    pl_e2e_redshift_ms = round(pl_transform_ms + pl_parquet_ms + pl_psycopg2_tuples_ms, 2)

    return {
        "tier": label,
        "input_records": len(records),
        "deduped_rows": len(pd_df),
        "parity_verified": True,
        "tuples_null_parity": tuples_null_safe,
        "arrow_schema": arrow_schema_fields,
        "pandas": {
            "json_transform_ms": pd_transform_ms,
            "parquet_io_ms": pd_parquet_ms,
            "sqlalchemy_bridge_ms": 0.0,
            "psycopg2_tuples_ms": pd_psycopg2_tuples_ms,
            "e2e_postgres_prep_ms": pd_e2e_postgres_ms,
            "e2e_redshift_prep_ms": pd_e2e_redshift_ms,
            "python_heap_peak_mib": round(pd_peak_mib, 2),
            "parquet_size_kb": pd_pq_kb,
        },
        "polars": {
            "json_transform_ms": pl_transform_ms,
            "parquet_io_ms": pl_parquet_ms,
            "sqlalchemy_to_pandas_bridge_ms": pl_to_pandas_bridge_ms,
            "arrow_zero_copy_bridge_ms": pl_to_arrow_zero_copy_ms,
            "psycopg2_tuples_ms": pl_psycopg2_tuples_ms,
            "e2e_postgres_prep_ms": pl_e2e_postgres_ms,
            "e2e_redshift_prep_ms": pl_e2e_redshift_ms,
            "python_heap_peak_mib": round(pl_peak_mib, 2),
            "parquet_size_kb": pl_pq_kb,
        },
        "speedups": {
            "json_transform_x": round(pd_transform_ms / max(pl_transform_ms, 0.01), 2),
            "parquet_io_x": round(pd_parquet_ms / max(pl_parquet_ms, 0.01), 2),
            "psycopg2_tuples_x": round(pd_psycopg2_tuples_ms / max(pl_psycopg2_tuples_ms, 0.01), 2),
            "e2e_postgres_with_bridge_x": round(
                pd_e2e_postgres_ms / max(pl_e2e_postgres_ms, 0.01), 2
            ),
            "e2e_redshift_x": round(pd_e2e_redshift_ms / max(pl_e2e_redshift_ms, 0.01), 2),
            "bridge_share_of_polars_pg_pct": round(
                (pl_to_pandas_bridge_ms / max(pl_e2e_postgres_ms, 0.01)) * 100.0,
                1,
            ),
        },
    }


def format_markdown_summary(report: dict[str, Any]) -> str:
    """Format benchmark results into readable Markdown comparison tables."""
    meta = report["metadata"]
    lines = [
        f"### Benchmark Environment (`{meta['python']}`, "
        f"`pandas {meta['pandas']}`, `polars {meta['polars']}`)",
        f"- **Dataset source:** `{meta['seed_source']}`",
        f"- **CPU / OS:** `{meta['platform']}` ({meta['repeats']} timed runs after warm-up)",
        "",
        "| Tier (Input -> Deduped) | Stage | pandas (ms) | Polars (ms) | Speedup | Notes |",
        "| :--- | :--- | ---: | ---: | ---: | :--- |",
    ]
    for tier in report["tiers"]:
        t_label = f"**{tier['tier']}** ({tier['input_records']:,} -> {tier['deduped_rows']:,})"
        pd_m = tier["pandas"]
        pl_m = tier["polars"]
        sp = tier["speedups"]
        pq_note = f"`{pd_m['parquet_size_kb']} KB` (pd) vs `{pl_m['parquet_size_kb']} KB` (pl)"
        br_note = f"**{sp['bridge_share_of_polars_pg_pct']:.1f}%** of Polars Postgres prep time"
        lines.extend(
            [
                f"| {t_label} | 1. JSON Transform & Dedup | {pd_m['json_transform_ms']:.2f} "
                f"| {pl_m['json_transform_ms']:.2f} | **{sp['json_transform_x']:.2f}x** "
                "| Rust expressions + `from_dicts` projection |",
                f"| | 2. Parquet Write + Read | {pd_m['parquet_io_ms']:.2f} "
                f"| {pl_m['parquet_io_ms']:.2f} | **{sp['parquet_io_x']:.2f}x** | {pq_note} |",
                f"| | 3a. SQLAlchemy Bridge (`to_pandas`) | 0.00 "
                f"| {pl_m['sqlalchemy_to_pandas_bridge_ms']:.2f} | _overhead_ | {br_note} |",
                f"| | 3b. Redshift Tuples (`execute_values`) | {pd_m['psycopg2_tuples_ms']:.2f} "
                f"| {pl_m['psycopg2_tuples_ms']:.2f} | **{sp['psycopg2_tuples_x']:.2f}x** "
                "| `itertuples+pd.isna` vs Rust `.rows()` |",
                f"| | **Net E2E (Postgres / SQLAlchemy)** | **{pd_m['e2e_postgres_prep_ms']:.2f}** "
                f"| **{pl_m['e2e_postgres_prep_ms']:.2f}** "
                f"| **{sp['e2e_postgres_with_bridge_x']:.2f}x** "
                "| Includes `to_pandas()` compatibility tax |",
                f"| | **Net E2E (Redshift / psycopg2)** | **{pd_m['e2e_redshift_prep_ms']:.2f}** "
                f"| **{pl_m['e2e_redshift_prep_ms']:.2f}** "
                f"| **{sp['e2e_redshift_x']:.2f}x** | Zero pandas bridge needed |",
            ]
        )
    return "\n".join(lines)


def run_suite(repeats: int = 5, output_json: Path = DEFAULT_OUTPUT_JSON) -> dict[str, Any]:
    """Execute the full 3-tier benchmark suite and write `benchmark_results.json`."""
    seed_records, seed_source = _load_seed_records(DEFAULT_STAGING_DIR)
    scales = [
        ("1x_daily", 1),
        ("7x_weekly", 7),
        ("30x_monthly", 30),
    ]
    tiers: list[dict[str, Any]] = []
    for label, mult in scales:
        batch = _scale_records(seed_records, mult)
        tiers.append(benchmark_tier(label, batch, repeats=repeats))

    report: dict[str, Any] = {
        "metadata": {
            "generated_at_utc": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "python": platform.python_version(),
            "platform": f"{platform.system()} {platform.release()} ({platform.machine()})",
            "pandas": pd.__version__,
            "polars": pl.__version__,
            "repeats": repeats,
            "seed_source": seed_source,
        },
        "tiers": tiers,
    }
    output_json.parent.mkdir(parents=True, exist_ok=True)
    output_json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


def main() -> None:
    """CLI entrypoint for `explorations/polars_vs_pandas_benchmark.py`."""
    parser = argparse.ArgumentParser(
        description="Benchmark pandas vs. Polars transformations and DB compatibility bridges."
    )
    parser.add_argument(
        "--repeats",
        type=int,
        default=5,
        help="Timed iterations per stage after warm-up (default: 5).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT_JSON,
        help="Destination JSON path for structured benchmark metrics.",
    )
    args = parser.parse_args()
    report = run_suite(repeats=args.repeats, output_json=args.output)
    print(format_markdown_summary(report))


if __name__ == "__main__":
    main()
