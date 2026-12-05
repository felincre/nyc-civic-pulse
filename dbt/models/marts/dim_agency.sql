with ranked_agencies as (
    select
        agency,
        agency_name,
        row_number() over (
            partition by agency
            order by length(agency_name) desc, agency_name asc
        ) as row_num
    from {{ ref('stg_nyc_311_requests') }}
),

base_agencies as (
    select
        agency,
        agency_name
    from ranked_agencies
    where row_num = 1
)

select
    {{ surrogate_key(['a.agency']) }} as agency_key,
    a.agency,
    a.agency_name,
    coalesce(s.department_group, 'General Municipal Services') as department_group,
    coalesce(s.target_sla_hours, 24.0) as target_sla_hours,
    coalesce(s.priority_tier, 'STANDARD') as priority_tier
from base_agencies a
left join {{ ref('stg_agency_sla_targets') }} s
    on a.agency = s.agency
