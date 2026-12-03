with boroughs as (
    select distinct borough from {{ ref('stg_nyc_311_requests') }}
    union
    select distinct borough from {{ ref('stg_nyc_hourly_weather') }}
)

select
    {{ surrogate_key(['borough']) }} as borough_key,
    borough
from boroughs
