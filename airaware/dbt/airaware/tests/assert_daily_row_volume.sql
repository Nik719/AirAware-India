-- Volume: each IST day since data starts should have at least half the median daily number of
-- sensor-hours. Days with no rows at all are caught too (date spine). Warn: upstream gaps happen.
{{ config(severity='warn') }}
with per_day as (
    select (hour at time zone 'Asia/Kolkata')::date as day, count(*) as sensor_hours
    from {{ ref('int_hourly_readings') }}
    group by 1
),
spine as (
    select generate_series(min(day), max(day), interval '1 day')::date as day from per_day
),
expected as (
    select percentile_cont(0.5) within group (order by sensor_hours) as median_sensor_hours from per_day
)
select s.day, coalesce(p.sensor_hours, 0) as sensor_hours, e.median_sensor_hours
from spine s
cross join expected e
left join per_day p using (day)
where coalesce(p.sensor_hours, 0) < 0.5 * e.median_sensor_hours
