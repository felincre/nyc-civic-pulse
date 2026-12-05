-- Operational OLTP reference catalog consumed by the ELT pipeline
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
