with seen as (
    select location_id,
           min(hour)                 as first_seen,
           max(hour)                 as last_seen,
           count(distinct sensor_id) as sensors_reporting
    from {{ ref('int_hourly_readings') }}
    group by 1
)

select
    s.location_id,
    s.station_name,
    s.station_label,
    s.city,
    s.lat,
    s.lon,
    s.parameters,
    seen.first_seen,
    seen.last_seen,
    coalesce(seen.sensors_reporting, 0) as sensors_reporting
from {{ ref('stg_stations') }} s
left join seen using (location_id)
