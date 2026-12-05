{{
    config(
        materialized='incremental',
        unique_key='unique_key',
        incremental_strategy='delete+insert'
    )
}}

with src as (
    select *
    from {{ ref('stg_nyc_311_requests') }}
    {% if is_incremental() %}
        where loaded_at >= (
            select coalesce(max(loaded_at), cast('1900-01-01' as timestamptz))
            from {{ this }}
        )
    {% endif %}
)

select
    s.unique_key,
    a.agency_key,
    b.borough_key,
    c.complaint_type_key,
    d.date_key,
    s.created_at,
    s.created_hour_utc,
    s.closed_at,
    s.updated_at,
    s.status,
    s.incident_zip,
    s.latitude,
    s.longitude,
    s.resolution_hours,
    s.is_closed,
    case
        when s.resolution_hours is not null and s.resolution_hours <= a.target_sla_hours then true
        else false
    end as is_sla_met,
    case
        when s.resolution_hours is not null and s.resolution_hours <= 24.0 then true
        else false
    end as is_sla_within_24h,
    s.partition_date,
    s.loaded_at
from src s
inner join {{ ref('dim_agency') }} a
    on s.agency = a.agency
inner join {{ ref('dim_borough') }} b
    on s.borough = b.borough
inner join {{ ref('dim_complaint_type') }} c
    on s.complaint_type = c.complaint_type
   and s.descriptor = c.descriptor
inner join {{ ref('dim_date') }} d
    on s.created_date_utc = d.date_day
