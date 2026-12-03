with all_dates as (
    select distinct created_date_utc as date_day from {{ ref('stg_nyc_311_requests') }}
    union
    select distinct observed_date_utc as date_day from {{ ref('stg_nyc_hourly_weather') }}
)

select
    cast(to_char(date_day, 'YYYYMMDD') as integer) as date_key,
    date_day,
    cast(extract(year from date_day) as integer) as year,
    cast(extract(month from date_day) as integer) as month,
    cast(extract(dow from date_day) as integer) as day_of_week,
    case when extract(dow from date_day) in (0, 6) then true else false end as is_weekend
from all_dates
