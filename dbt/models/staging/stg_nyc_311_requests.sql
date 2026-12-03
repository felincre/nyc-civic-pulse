with ranked as (
    select
        cast(unique_key as varchar(32)) as unique_key,
        cast(created_at as timestamptz) as created_at,
        cast(closed_at as timestamptz) as closed_at,
        cast(updated_at as timestamptz) as updated_at,
        upper(trim(coalesce(agency, 'UNKNOWN'))) as agency,
        trim(coalesce(agency_name, 'UNKNOWN')) as agency_name,
        trim(coalesce(complaint_type, 'UNKNOWN')) as complaint_type,
        trim(coalesce(descriptor, 'NONE')) as descriptor,
        upper(trim(coalesce(borough, 'UNKNOWN'))) as borough,
        trim(coalesce(incident_zip, '00000')) as incident_zip,
        initcap(trim(coalesce(status, 'Unknown'))) as status,
        cast(latitude as double precision) as latitude,
        cast(longitude as double precision) as longitude,
        cast(partition_date as date) as partition_date,
        cast(loaded_at as timestamptz) as loaded_at,
        row_number() over (
            partition by unique_key
            order by updated_at desc, loaded_at desc
        ) as row_num
    from {{ source('raw', 'nyc_311_requests') }}
    where unique_key is not null
      and created_at is not null
)

select
    unique_key,
    created_at,
    date_trunc('hour', created_at) as created_hour_utc,
    cast(created_at as date) as created_date_utc,
    closed_at,
    updated_at,
    agency,
    agency_name,
    complaint_type,
    descriptor,
    borough,
    incident_zip,
    status,
    latitude,
    longitude,
    case
        when closed_at is not null and closed_at >= created_at
            then round(cast(extract(epoch from (closed_at - created_at)) / 3600.0 as numeric), 2)
        else null
    end as resolution_hours,
    case when status = 'Closed' then true else false end as is_closed,
    partition_date,
    loaded_at
from ranked
where row_num = 1
