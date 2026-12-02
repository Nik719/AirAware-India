-- Rolling averages per city and pollutant on a complete hour grid (so gaps count as missing):
-- 24 h for PM10, PM2.5, NO2, SO2, NH3; 8 h for O3 and CO. hours_covered = hours with data in the window.
{{ config(indexes=[{'columns': ['city', 'hour']}]) }}

with hourly as (
    select * from {{ ref('int_city_pollutant_hourly') }}
),

bounds as (
    select min(hour) as lo, max(hour) as hi from hourly
),

grid as (
    select p.city, p.parameter, s.hour
    from (select distinct city, parameter from hourly) p
    cross join (select generate_series(lo, hi, interval '1 hour') as hour from bounds) s
),

joined as (
    select g.city, g.parameter, g.hour, h.value, h.stations_reporting
    from grid g
    left join hourly h using (city, parameter, hour)
),

rolled as (
    select
        *,
        case when parameter in ('o3', 'co') then 8 else 24 end as window_hours,
        case when parameter in ('o3', 'co') then avg(value) over w8 else avg(value) over w24 end     as rolling_avg,
        case when parameter in ('o3', 'co') then count(value) over w8 else count(value) over w24 end as hours_covered
    from joined
    window
        w24 as (partition by city, parameter order by hour rows between 23 preceding and current row),
        w8  as (partition by city, parameter order by hour rows between 7 preceding and current row)
)

select
    city,
    parameter,
    hour,
    value                                         as hourly_value,
    stations_reporting,
    window_hours,
    rolling_avg,
    hours_covered,
    hours_covered >= {{ naqi_min_hours('parameter') }} as has_min_coverage
from rolled
where rolling_avg is not null
