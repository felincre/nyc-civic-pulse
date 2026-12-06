# Explorations Lab — Polars vs. Pandas Performance & Compatibility

This folder contains reproducible empirical benchmarks and compatibility validations comparing **pandas (`3.1.2`)** and **Polars (`2.2.0`)** across the real **NYC Civic Pulse** ELT pipeline.

## Contents

| File | Purpose |
| :--- | :--- |
| `polars_vs_pandas_benchmark.py` | End-to-end benchmark & parity suite across **1x Daily** (~13.2k rows), **7x Weekly** (~92.5k rows), and **30x Monthly** (~396.6k rows) workloads (`make benchmark`). |
| `polars_compatibility_and_savings.ipynb` | Pre-executed Jupyter Notebook validating row-level parity, Arrow schemas, stage-by-stage latencies, Compatibility Bridge costs, and the `11.4x` raw JSON vs. `list[dict]` bottleneck. |
| `benchmark_results.json` | Machine-readable empirical metrics captured from real staged NYC 311 data. |

## Reproduce Locally

```bash
make benchmark
# Equivalent to: uv run python explorations/polars_vs_pandas_benchmark.py --repeats 3
```

You can also run the production CLI with either engine:

```bash
uv run nyc-civic-pulse --date 2025-11-15 --engine pandas
uv run nyc-civic-pulse --date 2025-11-15 --engine polars
```

---

## Empirical Results Summary (`13,221` real base rows/day, median of 3 runs)

| Workload Tier | Pipeline Stage | pandas (ms) | Polars (ms) | Speedup / Delta | Engineering Observation |
| :--- | :--- | ---: | ---: | ---: | :--- |
| **1x Daily** (`13,882` -> `13,221`) | 1. JSON Transform & Dedup | `134.36` | `97.82` | **1.37x** | Capped by CPython `list[dict]` iteration |
| | 2. Parquet Write + Read | `23.11` | `16.90` | **1.37x** | `581.1 KB` (pd) vs `397.3 KB` (pl, **-31.6%**) |
| | 3a. SQLAlchemy Bridge (`to_pandas`) | `0.00` | `2.43` | _+2.43 ms tax_ | **2.1%** of Polars Postgres prep time |
| | 3b. Redshift Tuples (`execute_values`) | `225.27` | `65.29` | **3.45x** | `itertuples + pd.isna` vs Rust `.rows()` |
| | **Net E2E (Postgres / SQLAlchemy)** | **`157.47`** | **`117.15`** | **1.34x** | Saves `~40 ms/day` after `to_pandas()` bridge |
| | **Net E2E (Redshift / psycopg2)** | **`382.74`** | **`180.01`** | **2.13x** | Zero pandas conversion needed |
| **7x Weekly** (`97,174` -> `92,547`) | 1. JSON Transform & Dedup | `783.61` | `597.71` | **1.31x** | Rust sort + `unique(keep='last')` |
| | 2. Parquet Write + Read | `90.89` | `31.87` | **2.85x** | `1,932.7 KB` (pd) vs `564.3 KB` (pl, **-70.8%**) |
| | 3a. SQLAlchemy Bridge (`to_pandas`) | `0.00` | `9.98` | _+9.98 ms tax_ | **1.6%** of Polars Postgres prep time |
| | 3b. Redshift Tuples (`execute_values`) | `1,793.96` | `498.42` | **3.60x** | Avoids Python-level `NaT`/`pd.NA` scrubbing |
| | **Net E2E (Postgres / SQLAlchemy)** | **`874.50`** | **`639.56`** | **1.37x** | Saves `~0.23s` per weekly batch |
| | **Net E2E (Redshift / psycopg2)** | **`2,668.46`** | **`1,128.00`** | **2.37x** | Saves `~1.54s` per weekly batch |
| **30x Monthly** (`416,460` -> `396,630`) | 1. JSON Transform & Dedup | `3,079.45` | `2,348.28` | **1.31x** | Python heap peak: `64.45 MiB` (pd) vs `0.01 MiB` (pl)* |
| | 2. Parquet Write + Read | `296.64` | `82.04` | **3.62x** | `6,670.9 KB` (pd) vs `2,180.1 KB` (pl, **-67.3%**) |
| | 3a. SQLAlchemy Bridge (`to_pandas`) | `0.00` | `25.17` | _+25.17 ms tax_ | **1.0%** of Polars Postgres prep time |
| | 3b. Redshift Tuples (`execute_values`) | `8,693.71` | `2,074.28` | **4.19x** | Saves `6.62s` on tuple serialization alone |
| | **Net E2E (Postgres / SQLAlchemy)** | **`3,376.09`** | **`2,455.49`** | **1.37x** | Saves `~0.92s` per monthly batch |
| | **Net E2E (Redshift / psycopg2)** | **`12,069.80`** | **`4,504.60`** | **2.68x** | Saves **`7.57s`** per monthly batch |

_\*Note on memory metrics:_ `tracemalloc` measures CPython heap allocations (`64.45 MiB` in `pandas` vs `0.01 MiB` in `Polars`). Polars allocates buffers in its native Rust Arrow allocator outside Python's garbage collector, eliminating GC pause spikes inside Airflow `LocalExecutor` processes while still consuming native OS RSS proportional to the Arrow buffers.

---

## Key Compatibility & Architecture Findings

1. **The CPython `list[dict]` Bottleneck (`1.37x` vs. `11.43x`):**
   When HTTP extractors return `response.json()` (`list[dict[str, Any]]`), both `pandas` and `Polars` must traverse boxed Python dictionaries across the CPython API, capping transformation speedups at `~1.31x–1.37x`. Passing raw UTF-8 JSON/NDJSON bytes directly to Polars' Rust SIMD parser (`pl.read_ndjson` / `pl.read_json`) bypasses Python dicts completely and reaches **`11.43x`** (`187.37 ms` -> `16.40 ms` on 13,221 rows).
2. **Asymmetric Database Driver Compatibility Overhead:**
   - **PostgreSQL (`SQLAlchemy` `to_sql`):** Adds a **compatibility tax** (`pl_df.to_pandas()`, `2.4 ms`–`25.2 ms` plus dual memory materialization) unless `ADBC` (`adbc-driver-postgresql`) or `COPY` is introduced.
   - **Amazon Redshift (`psycopg2` `execute_values`):** Eliminates a major `pandas` bottleneck! Because `psycopg2` rejects `pandas` `NaT`/`pd.NA`, `pandas` requires cell-by-cell Python scrubbing (`8.69s` at 400k rows), whereas `pl_df.rows()` emits null-safe Python `None` tuples natively in Rust (`2.07s`, **4.19x faster**).
3. **Mixed ISO-8601 Timestamp Edge Case Caught by Cross-Engine Testing:**
   Both `pandas >= 2.0` (`pd.to_datetime` without `format="ISO8601"`) and `Polars` (`.str.to_datetime` single-format inference) silently coerce secondary ISO formats (e.g., mixing `.000` and trailing `Z`) to `NaT`/`null`. Running strict cross-engine parity tests (`tests/test_transform_polars.py`) exposed this edge case and hardened both engines (`format="ISO8601"` in `transform.py` and `pl.coalesce` chrono patterns in `transform_polars.py`).
4. **Arrow String Offset Evolution (`string` vs. `large_string`):**
   `pandas 2.x` inside the Airflow 3 container writes 32-bit Arrow `string` offsets, while `Polars 2.x` and `pandas 3.x` write 64-bit `large_string` offsets. Both read back cleanly in `load.py` and `pyarrow`, and Polars' default Zstd Parquet encoding shrinks staging footprint by **32%–71%**.
5. **Architectural Recommendation:**
   - Keep **`pandas` as the default** for daily incremental Airflow runs (`~13k rows/day`), where total transformation time is `~0.13s` and avoiding extra container dependencies (`~50 MB` `polars-runtime-32` wheel) keeps the base stack lean.
   - Use **`--engine polars`** for multi-week/monthly historical backfills, S3/Parquet archival (up to **71% storage reduction**), and **Amazon Redshift** bulk loads (**2.68x faster** end-to-end preparation).
