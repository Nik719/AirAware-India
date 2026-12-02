-- Stream rows from the Kafka consumer, typed and converted to NAQI units.
{{ config(materialized='view') }}

with src as (
    select * from {{ source('raw', 'stream_readings') }}
)

select
    location_id,
    sensor_id,
    lower(parameter)                                   as parameter,
    unit                                               as unit_raw,
    value                                              as value_raw,
    measured_at,
    ingested_at                                        as loaded_at,
    'stream'::text                                     as source,
    {{ naqi_value('lower(parameter)', 'value', 'unit') }} as value,
    {{ naqi_unit('lower(parameter)') }}                as unit,
    {{ is_plausible('lower(parameter)', naqi_value('lower(parameter)', 'value', 'unit')) }} as is_plausible
from src
