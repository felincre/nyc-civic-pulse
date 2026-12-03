{% snapshot snap_service_request_status %}

{{
    config(
        unique_key='unique_key',
        strategy='timestamp',
        updated_at='updated_at'
    )
}}

select
    unique_key,
    agency,
    borough,
    complaint_type,
    status,
    closed_at,
    updated_at
from {{ ref('stg_nyc_311_requests') }}

{% endsnapshot %}
