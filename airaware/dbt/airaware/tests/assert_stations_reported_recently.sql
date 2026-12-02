-- Missing stations: every chosen station should have reported within the last 7 days.
{{ config(severity='warn') }}
select location_id, station_label, city, last_seen
from {{ ref('dim_station') }}
where last_seen is null or last_seen < now() - interval '7 days'
