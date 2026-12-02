-- Daily summary per city and pollutant (IST calendar day).
-- daily_avg feeds the 24 h AQI; max_8h_avg (O3, CO) feeds the 8 h pollutants.
{{ config(indexes=[{'columns': ['city', 'date_ist', 'parameter'], 'unique': true}]) }}

with hourly as (
    select *, (hour at time zone 'Asia/Kolkata')::date as date_ist
    from {{ ref('int_city_pollutant_hourly') }}
),

rolling_8h as (
    select city, parameter, (hour at time zone 'Asia/Kolkata')::date as date_ist,
           max(rolling_avg) as max_8h_avg
    from {{ ref('int_pollutant_rolling') }}
    where window_hours = 8 and has_min_coverage
    group by 1, 2, 3
)

select
    h.city,
    h.date_ist,
    h.parameter,
    {{ naqi_unit('h.parameter') }}   as unit,
    avg(h.value)                    as daily_avg,
    min(h.value)                    as daily_min,
    max(h.value)                    as daily_max,
    count(*)                        as hours_covered,
    r.max_8h_avg
from hourly h
left join rolling_8h r using (city, parameter, date_ist)
group by h.city, h.date_ist, h.parameter, r.max_8h_avg
