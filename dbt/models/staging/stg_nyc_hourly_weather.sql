with ranked as (
    select
        upper(trim(borough)) as borough,
        cast(observed_at as timestamptz) as observed_at,
        cast(temperature_c as double precision) as temperature_c,
        cast(precipitation_mm as double precision) as precipitation_mm,
        cast(wind_speed_kmh as double precision) as wind_speed_kmh,
        cast(weather_code as bigint) as weather_code,
        cast(partition_date as date) as partition_date,
        cast(loaded_at as timestamptz) as loaded_at,
        row_number() over (
            partition by upper(trim(borough)), observed_at
            order by loaded_at desc
        ) as row_num
    from {{ source('raw', 'nyc_hourly_weather') }}
    where borough is not null
      and observed_at is not null
)

select
    {{ surrogate_key(['borough', 'observed_at']) }} as weather_observation_key,
    borough,
    observed_at,
    cast(observed_at as date) as observed_date_utc,
    temperature_c,
    precipitation_mm,
    wind_speed_kmh,
    weather_code,
    case when coalesce(precipitation_mm, 0) > 0 then true else false end as is_rainy,
    case when coalesce(temperature_c, 99) <= 0 then true else false end as is_freezing,
    case
        when coalesce(precipitation_mm, 0) >= 5.0 or coalesce(wind_speed_kmh, 0) >= 40.0 then 'SEVERE'
        when coalesce(precipitation_mm, 0) > 0 then 'RAIN'
        when coalesce(temperature_c, 99) <= 0 then 'COLD'
        else 'MILD'
    end as weather_severity,
    partition_date,
    loaded_at
from ranked
where row_num = 1
