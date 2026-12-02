-- One row per sensor per hour: the hourly mean of its readings, archive preferred over stream.
-- Incremental: each run rebuilds the trailing `lookback_days` (archive files get patched late).
{{ config(
    materialized='incremental',
    unique_key=['sensor_id', 'hour'],
    incremental_strategy='delete+insert',
    indexes=[{'columns': ['city', 'parameter', 'hour']}, {'columns': ['sensor_id', 'hour'], 'unique': true}],
) }}

{% set cutoff %}
  {% if is_incremental() %}
    where measured_at >= (select max(hour) from {{ this }}) - interval '{{ var("lookback_days") }} days'
  {% endif %}
{% endset %}

with readings as (
    select location_id, sensor_id, parameter, value, measured_at, source
    from {{ ref('stg_archive_readings') }} {{ cutoff }}
    union all
    select location_id, sensor_id, parameter, value, measured_at, source
    from {{ ref('stg_stream_readings') }} {{ cutoff }}
),

plausible as (
    -- impossible values (negative, above sane caps, unknown units) never reach the AQI
    select r.* from readings r
    where r.value is not null and {{ is_plausible('r.parameter', 'r.value') }}
),

hourly as (
    select
        sensor_id,
        location_id,
        parameter,
        source,
        date_trunc('hour', measured_at) as hour,
        avg(value)                      as value,
        count(*)                        as n_readings
    from plausible
    group by 1, 2, 3, 4, 5
),

ranked as (
    select *,
        row_number() over (partition by sensor_id, hour
                           order by case source when 'archive' then 0 else 1 end) as rn
    from hourly
)

select
    r.sensor_id,
    r.location_id,
    s.city,
    r.parameter,
    r.hour,
    r.value,
    r.n_readings,
    r.source
from ranked r
join {{ ref('stg_stations') }} s using (location_id)
where r.rn = 1
