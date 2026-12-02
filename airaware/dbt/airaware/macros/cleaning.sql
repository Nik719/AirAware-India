{%- macro naqi_value(pollutant, value, unit) -%}
  {#- CPCB CO arrives from OpenAQ labelled "ppb" but the numbers are mg/m³ (median 0.6, which
      is impossible in ppb: background CO is ~100+ ppb). Relabel it before converting. -#}
  {{ to_naqi_units(pollutant, value,
      "case when " ~ pollutant ~ " = 'co' and " ~ normalise_unit(unit) ~ " = 'ppb' then 'mg/m3' else " ~ unit ~ " end") }}
{%- endmacro -%}

{%- macro naqi_unit(pollutant) -%}
  (case when {{ pollutant }} = 'co' then 'mg/m³' else 'µg/m³' end)
{%- endmacro -%}

{%- macro plausible_caps() -%}
  {#- Upper limits in NAQI units; anything above is a sensor fault, not air. -#}
  {{ return({"pm25": 1500, "pm10": 3000, "no2": 2000, "so2": 3000, "o3": 2000, "co": 50, "nh3": 3000}) }}
{%- endmacro -%}

{%- macro is_plausible(pollutant, value) -%}
  (coalesce({{ value }} >= 0 and {{ value }} < case {{ pollutant }}
    {%- for p, cap in plausible_caps().items() %} when '{{ p }}' then {{ cap }}{% endfor %} end, false))
{%- endmacro -%}
