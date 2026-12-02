-- City-level hourly concentration: mean across the city's stations (QC-passed sensor-hours only).
select
    city,
    parameter,
    hour,
    avg(value)                   as value,
    count(distinct location_id)  as stations_reporting
from {{ ref('int_hourly_readings_qc') }}
where passes_qc
group by 1, 2, 3
