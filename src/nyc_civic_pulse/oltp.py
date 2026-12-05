"""Extractor for the auxiliary operational PostgreSQL database (OLTP SLA catalog)."""

from __future__ import annotations

import logging
from datetime import date

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from nyc_civic_pulse.config import OltpSettings, load_oltp_settings

logger = logging.getLogger(__name__)

AGENCY_SLA_COLUMNS: list[str] = [
    "agency",
    "department_group",
    "target_sla_hours",
    "priority_tier",
    "updated_at",
    "partition_date",
]

OLTP_BOOTSTRAP_SQL: str = """
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS ops.agency_sla_targets (
    agency VARCHAR(64) PRIMARY KEY,
    department_group VARCHAR(128) NOT NULL,
    target_sla_hours DOUBLE PRECISION NOT NULL,
    priority_tier VARCHAR(32) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO ops.agency_sla_targets (agency, department_group, target_sla_hours, priority_tier)
VALUES
    ('FDNY', 'Public Safety & Emergency', 4.0, 'CRITICAL'),
    ('NYPD', 'Public Safety & Emergency', 8.0, 'HIGH'),
    ('HPD', 'Housing & Buildings', 24.0, 'HIGH'),
    ('DSNY', 'Sanitation & Environment', 24.0, 'STANDARD'),
    ('DOHMH', 'Health & Human Services', 24.0, 'HIGH'),
    ('DEP', 'Sanitation & Environment', 36.0, 'STANDARD'),
    ('DOT', 'Transportation & Infrastructure', 48.0, 'STANDARD'),
    ('DPR', 'Parks & Recreation', 48.0, 'LOW'),
    ('TLC', 'Transportation & Infrastructure', 48.0, 'STANDARD'),
    ('DOB', 'Housing & Buildings', 72.0, 'STANDARD')
ON CONFLICT (agency) DO NOTHING;
"""


def ensure_oltp_seed_table(engine: Engine) -> None:
    """Idempotently ensure `ops.agency_sla_targets` exists and is seeded in Postgres.

    Args:
        engine: Active SQLAlchemy Engine connected to the operational PostgreSQL DB.
    """
    with engine.begin() as conn:
        conn.execute(text(OLTP_BOOTSTRAP_SQL))


def extract_agency_sla_targets(
    partition_date: date,
    settings: OltpSettings | None = None,
    engine: Engine | None = None,
) -> pd.DataFrame:
    """Extract municipal agency SLA targets from the auxiliary OLTP PostgreSQL DB.

    Args:
        partition_date: Logical UTC date stamped onto the extracted snapshot.
        settings: Optional OltpSettings; loaded from environment if omitted.
        engine: Optional pre-built SQLAlchemy Engine (for testing/reuse).

    Returns:
        Normalized DataFrame conforming to `AGENCY_SLA_COLUMNS`.
    """
    owns_engine = engine is None
    active_engine = engine or create_engine(
        (settings or load_oltp_settings()).build_sqlalchemy_url(),
        pool_pre_ping=True,
    )
    try:
        ensure_oltp_seed_table(active_engine)
        query = text(
            """
            SELECT agency, department_group, target_sla_hours, priority_tier, updated_at
            FROM ops.agency_sla_targets
            ORDER BY agency;
            """
        )
        with active_engine.connect() as conn:
            df = pd.read_sql_query(query, con=conn)
    finally:
        if owns_engine:
            active_engine.dispose()

    if df.empty:
        return pd.DataFrame(
            {
                "agency": pd.Series(dtype="string"),
                "department_group": pd.Series(dtype="string"),
                "target_sla_hours": pd.Series(dtype="float64"),
                "priority_tier": pd.Series(dtype="string"),
                "updated_at": pd.Series(dtype="datetime64[us, UTC]"),
                "partition_date": pd.Series(dtype="object"),
            }
        )

    out = pd.DataFrame(
        {
            "agency": df["agency"].astype("string").str.strip().str.upper(),
            "department_group": df["department_group"].astype("string").str.strip(),
            "target_sla_hours": pd.to_numeric(df["target_sla_hours"], errors="coerce").astype(
                "float64"
            ),
            "priority_tier": df["priority_tier"].astype("string").str.strip().str.upper(),
            "updated_at": pd.to_datetime(df["updated_at"], utc=True).dt.as_unit("us"),
            "partition_date": partition_date,
        }
    )
    logger.info("Extracted %d agency SLA target rows from OLTP Postgres.", len(out))
    return out[AGENCY_SLA_COLUMNS]
