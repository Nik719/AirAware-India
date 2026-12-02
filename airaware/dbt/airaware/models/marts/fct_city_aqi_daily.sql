-- Daily NAQI per city (IST day): 24 h pollutants use the day's average (needs 16+ hours),
-- O3 and CO use the day's highest 8 h average (needs 6 of 8 hours).
{{ config(indexes=[{'columns': ['city', 'date_ist'], 'unique': true}]) }}

with subs as (
    select
        city,
        date_ist,
        parameter,
        case when parameter in ('o3', 'co') then max_8h_avg else daily_avg end as concentration,
        {{ naqi_subindex('parameter',
             "case when parameter in ('o3', 'co') then max_8h_avg else daily_avg end") }} as sub_index
    from {{ ref('fct_city_pollutant_daily') }}
    where (parameter in ('o3', 'co') and max_8h_avg is not null)
       or (parameter not in ('o3', 'co') and hours_covered >= {{ var('min_hours_24h') }})
)

{{ naqi_overall('subs', ['city', 'date_ist']) }}
