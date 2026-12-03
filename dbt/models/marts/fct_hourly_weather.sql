{{
    config(
        materialized='incremental',
        unique_key='weather_observation_key',
        incremental_strategy='delete+insert'
    )
}}

with src as (
    select *
    from {{ ref('stg_nyc_hourly_weather') }}
    {% if is_incremental() %}
        where loaded_at >= (
            select coalesce(max(loaded_at), cast('1900-01-01' as timestamptz))
            from {{ this }}
        )
    {% endif %}
)

select
    s.weather_observation_key,
    b.borough_key,
    d.date_key,
    s.observed_at,
    s.temperature_c,
    s.precipitation_mm,
    s.wind_speed_kmh,
    s.weather_code,
    s.is_rainy,
    s.is_freezing,
    s.weather_severity,
    s.partition_date,
    s.loaded_at
from src s
inner join {{ ref('dim_borough') }} b
    on s.borough = b.borough
inner join {{ ref('dim_date') }} d
    on s.observed_date_utc = d.date_day
