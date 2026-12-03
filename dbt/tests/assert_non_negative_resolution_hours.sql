-- Singular business-rule test: resolution_hours must never be negative.
select
    unique_key,
    created_at,
    closed_at,
    resolution_hours
from {{ ref('fct_service_requests') }}
where resolution_hours < 0
