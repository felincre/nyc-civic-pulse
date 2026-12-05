with ranked as (
    select
        upper(trim(agency)) as agency,
        trim(department_group) as department_group,
        cast(target_sla_hours as double precision) as target_sla_hours,
        upper(trim(priority_tier)) as priority_tier,
        cast(updated_at as timestamptz) as updated_at,
        cast(partition_date as date) as partition_date,
        cast(loaded_at as timestamptz) as loaded_at,
        row_number() over (
            partition by upper(trim(agency))
            order by updated_at desc, loaded_at desc
        ) as row_num
    from {{ source('raw', 'agency_sla_targets') }}
    where agency is not null
)

select
    agency,
    department_group,
    target_sla_hours,
    priority_tier,
    updated_at,
    partition_date,
    loaded_at
from ranked
where row_num = 1
