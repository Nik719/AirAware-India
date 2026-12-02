-- Archive rows, typed and converted to NAQI units (µg/m³; CO in mg/m³).
{{ config(materialized='view') }}

with src as (
    select * from {{ source('raw', 'archive_readings') }}
)

select
    location_id,
    sensor_id,
    lower(parameter)                                   as parameter,
    unit                                               as unit_raw,
    value                                              as value_raw,
    measured_at,
    loaded_at,
    'archive'::text                                    as source,
    {{ naqi_value('lower(parameter)', 'value', 'unit') }} as value,
    {{ naqi_unit('lower(parameter)') }}                as unit,
    {{ is_plausible('lower(parameter)', naqi_value('lower(parameter)', 'value', 'unit')) }} as is_plausible
from src
