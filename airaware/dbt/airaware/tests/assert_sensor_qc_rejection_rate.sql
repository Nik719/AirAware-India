-- Sensors losing more than 20% of their hours to QC flags (stuck or PM2.5 > PM10). Warn only:
-- it points at stations whose data should be read with care, not at a pipeline bug.
{{ config(severity='warn') }}
select city, location_id, sensor_id, parameter,
    count(*) as hours,
    sum((not passes_qc)::int) as rejected,
    round(100.0 * sum((not passes_qc)::int) / count(*), 1) as pct_rejected
from {{ ref('int_hourly_readings_qc') }}
group by 1, 2, 3, 4
having sum((not passes_qc)::int) > 0.2 * count(*)
