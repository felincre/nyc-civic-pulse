"""Offline AST convention tests for the Apache Airflow 3 DAG."""

from __future__ import annotations

import ast
from pathlib import Path

DAG_PATH = Path(__file__).resolve().parents[1] / "dags" / "nyc_civic_daily_elt.py"


def _parse_dag_ast() -> tuple[str, ast.Module]:
    """Read and parse the Airflow 3 DAG source file into an AST."""
    source = DAG_PATH.read_text(encoding="utf-8")
    return source, ast.parse(source, filename=str(DAG_PATH))


def test_dag_uses_airflow3_sdk_and_data_interval_timetable() -> None:
    """Verify DAG imports Airflow 3 `airflow.sdk` and `CronDataIntervalTimetable`."""
    _, tree = _parse_dag_ast()

    imported_from: dict[str, set[str]] = {}
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and node.module:
            imported_from.setdefault(node.module, set()).update(
                alias.name for alias in node.names
            )

    assert "airflow.sdk" in imported_from
    assert {"dag", "task", "Variable"}.issubset(imported_from["airflow.sdk"])
    assert "airflow.timetables.interval" in imported_from
    assert "CronDataIntervalTimetable" in imported_from["airflow.timetables.interval"]


def test_dag_never_uses_today_or_now_for_windowing() -> None:
    """Ensure DAG relies on `data_interval_start` and never calls `.today()` or `.now()`."""
    source, tree = _parse_dag_ast()

    forbidden_attrs = {"today", "now", "utcnow"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            assert node.func.attr not in forbidden_attrs, (
                f"Non-deterministic call `.{node.func.attr}()` forbidden in DAG."
            )

    assert "data_interval_start" in source


def test_dag_has_no_heavy_top_level_imports() -> None:
    """Ensure heavy ETL libraries are imported inside tasks, not at DAG parse time."""
    _, tree = _parse_dag_ast()
    heavy_modules = {"pandas", "pyarrow", "requests", "sqlalchemy", "psycopg2"}

    for node in tree.body:
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name.split(".")[0] not in heavy_modules
        elif isinstance(node, ast.ImportFrom) and node.module:
            assert node.module.split(".")[0] not in heavy_modules


def test_dag_uses_isolated_dbt_venv_and_retries() -> None:
    """Verify dbt task executes via `/opt/dbt_venv/bin/dbt` and retries are configured."""
    source, _ = _parse_dag_ast()
    assert "/opt/dbt_venv/bin/dbt" in source
    assert "dbt build" in source or 'f"{DBT_BIN} build "' in source
    assert '"retries": 2' in source
