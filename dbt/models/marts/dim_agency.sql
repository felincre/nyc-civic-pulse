with ranked_agencies as (
    select
        agency,
        agency_name,
        row_number() over (
            partition by agency
            order by length(agency_name) desc, agency_name asc
        ) as row_num
    from {{ ref('stg_nyc_311_requests') }}
)

select
    {{ surrogate_key(['agency']) }} as agency_key,
    agency,
    agency_name
from ranked_agencies
where row_num = 1
