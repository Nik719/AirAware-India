-- Rolling NAQI per city and hour (24 h / 8 h averages ending at that hour).
-- Used by the "now" panels and the Severe alert. Only valid city-hours (CPCB rule) appear.
{{ config(indexes=[{'columns': ['city', 'hour'], 'unique': true}, {'columns': ['hour']}]) }}

with subs as (
    select
        city,
        hour,
        parameter,
        rolling_avg,
        {{ naqi_subindex('parameter', 'rolling_avg') }} as sub_index
    from {{ ref('int_pollutant_rolling') }}
    where has_min_coverage
),

overall as (
    {{ naqi_overall('subs', ['city', 'hour']) }}
)

select
    o.*,
    (o.hour at time zone 'Asia/Kolkata') as hour_ist
from overall o
