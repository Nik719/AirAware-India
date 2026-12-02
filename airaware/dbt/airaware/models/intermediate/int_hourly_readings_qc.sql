-- Quality flags on sensor-hours. Flagged hours stay here for inspection but are left out of
-- the city averages (int_city_pollutant_hourly) and so out of every AQI.
--   is_flatline:     a PM sensor repeating the exact same hourly value for 8+ consecutive hours
--                    (stuck at instrument ceiling, e.g. PM2.5 = 800 for 18 h, or a daily value
--                    copied into every hour).
--   is_pm_inversion: PM2.5 well above PM10 at the same station and hour (PM2.5 is a subset of
--                    PM10, so this is a sensor fault): pm25 > pm10 + 20 and pm25 > 1.5 * pm10.
{{ config(indexes=[{'columns': ['city', 'parameter', 'hour']}]) }}

with h as (
    select * from {{ ref('int_hourly_readings') }}
),

runs as (
    -- gaps-and-islands: consecutive hours with the same rounded value share a run id
    select sensor_id, hour,
        count(*) over (partition by sensor_id, run_value, run_id) as run_length
    from (
        select sensor_id, hour, round(value::numeric, 2) as run_value,
            hour - (row_number() over (partition by sensor_id, round(value::numeric, 2) order by hour))
                   * interval '1 hour' as run_id
        from h
        where parameter in ('pm25', 'pm10')
    ) x
),

pm_pairs as (
    select location_id, hour,
        max(case when parameter = 'pm25' then value end) as pm25,
        max(case when parameter = 'pm10' then value end) as pm10
    from h
    where parameter in ('pm25', 'pm10')
    group by 1, 2
)

select
    h.*,
    coalesce(r.run_length >= {{ var('flatline_hours') }}, false)                    as is_flatline,
    coalesce(h.parameter in ('pm25', 'pm10')
             and p.pm25 > p.pm10 + 20 and p.pm25 > 1.5 * p.pm10, false)             as is_pm_inversion,
    not (coalesce(r.run_length >= {{ var('flatline_hours') }}, false)
         or coalesce(h.parameter in ('pm25', 'pm10')
                     and p.pm25 > p.pm10 + 20 and p.pm25 > 1.5 * p.pm10, false))     as passes_qc
from h
left join runs r using (sensor_id, hour)
left join pm_pairs p using (location_id, hour)
