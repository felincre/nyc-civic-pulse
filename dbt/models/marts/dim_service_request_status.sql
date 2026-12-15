{{ config(materialized='view') }}

select
    dbt_scd_id as status_history_key,
    unique_key,
    agency,
    borough,
    complaint_type,
    status,
    closed_at,
    updated_at,
    dbt_valid_from as valid_from,
    dbt_valid_to as valid_to,
    (dbt_valid_to is null) as is_current
from {{ ref('snap_service_request_status') }}
