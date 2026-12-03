with distinct_types as (
    select distinct
        complaint_type,
        descriptor
    from {{ ref('stg_nyc_311_requests') }}
)

select
    {{ surrogate_key(['complaint_type', 'descriptor']) }} as complaint_type_key,
    complaint_type,
    descriptor
from distinct_types
