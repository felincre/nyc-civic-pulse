with daily_requests as (
    select
        f.date_key,
        f.borough_key,
        f.agency_key,
        count(*) as total_requests,
        sum(case when f.is_closed then 1 else 0 end) as closed_requests,
        sum(case when f.is_sla_met then 1 else 0 end) as sla_met_requests,
        sum(case when f.is_sla_within_24h then 1 else 0 end) as sla_within_24h_requests,
        round(cast(avg(f.resolution_hours) as decimal(12, 2)), 2) as avg_resolution_hours
    from {{ ref('fct_service_requests') }} f
    group by 1, 2, 3
),

daily_weather as (
    select
        w.date_key,
        w.borough_key,
        round(cast(avg(w.temperature_c) as decimal(12, 2)), 2) as avg_temp_c,
        round(cast(min(w.temperature_c) as decimal(12, 2)), 2) as min_temp_c,
        round(cast(max(w.temperature_c) as decimal(12, 2)), 2) as max_temp_c,
        round(cast(sum(w.precipitation_mm) as decimal(12, 2)), 2) as total_precipitation_mm,
        sum(case when w.is_rainy then 1 else 0 end) as rainy_hours
    from {{ ref('fct_hourly_weather') }} w
    group by 1, 2
)

select
    {{ surrogate_key(['r.date_key', 'r.borough_key', 'r.agency_key']) }} as daily_impact_key,
    d.date_day,
    d.is_weekend,
    b.borough,
    a.agency,
    a.agency_name,
    a.department_group,
    a.target_sla_hours,
    r.total_requests,
    r.closed_requests,
    round(
        cast(r.closed_requests * 100.0 / nullif(r.total_requests, 0) as decimal(12, 2)),
        2
    ) as closure_rate_pct,
    r.sla_met_requests,
    r.sla_within_24h_requests,
    r.avg_resolution_hours,
    w.avg_temp_c,
    w.min_temp_c,
    w.max_temp_c,
    w.total_precipitation_mm,
    coalesce(w.rainy_hours, 0) as rainy_hours
from daily_requests r
inner join {{ ref('dim_date') }} d
    on r.date_key = d.date_key
inner join {{ ref('dim_borough') }} b
    on r.borough_key = b.borough_key
inner join {{ ref('dim_agency') }} a
    on r.agency_key = a.agency_key
left join daily_weather w
    on r.date_key = w.date_key
   and r.borough_key = w.borough_key
