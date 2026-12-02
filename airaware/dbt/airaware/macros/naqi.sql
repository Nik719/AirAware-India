{#-
  Indian National AQI (CPCB) in SQL. Mirrors ingestion/aqi.py exactly; the seed
  naqi_parity_cases and tests/assert_naqi_macro_parity.sql check that it does.
-#}

{%- macro naqi_upper_bounds() -%}
  {#- Upper concentration bound of each band, for AQI bands 0-50, 51-100, 101-200, 201-300, 301-400, 401-500. -#}
  {{ return({
      "pm10": [50, 100, 250, 350, 430],
      "pm25": [30, 60, 90, 120, 250],
      "no2":  [40, 80, 180, 280, 400],
      "o3":   [50, 100, 168, 208, 748],
      "co":   [1.0, 2.0, 10, 17, 34],
      "so2":  [40, 80, 380, 800, 1600],
      "nh3":  [200, 400, 800, 1200, 1800],
  }) }}
{%- endmacro -%}

{%- macro naqi_averaging_hours() -%}
  {{ return({"pm10": 24, "pm25": 24, "no2": 24, "so2": 24, "nh3": 24, "o3": 8, "co": 8}) }}
{%- endmacro -%}


{%- macro naqi_subindex(pollutant, concentration) -%}
  {#- Sub-index (integer 0-500) for a pollutant column and a concentration in NAQI units.
      Linear interpolation inside the band; above the last breakpoint the previous band
      width is reused and the result capped at 500; rounded half up. Null if missing or < 0. -#}
  {%- set aqi_bounds = [0, 50, 100, 200, 300, 400, 500] -%}
  (case
    when {{ concentration }} is null or {{ concentration }} < 0 then null
  {%- for pol, bounds in naqi_upper_bounds().items() %}
    {%- set highs = bounds + [bounds[-1] + (bounds[-1] - bounds[-2])] %}
    {%- set lows = [0] + bounds %}
    when {{ pollutant }} = '{{ pol }}' then
      floor(least(
        case
        {%- for i in range(highs | length) %}
          {%- if not loop.last %}
          when ({{ concentration }})::double precision <= {{ highs[i] }} then
          {%- else %}
          else
          {%- endif %}
            {{ aqi_bounds[i] }} + ({{ aqi_bounds[i + 1] }} - {{ aqi_bounds[i] }})::double precision
                 * (({{ concentration }})::double precision - {{ lows[i] }}) / ({{ highs[i] }} - {{ lows[i] }})
        {%- endfor %}
        end, 500) + 0.5)::int
  {%- endfor %}
  end)
{%- endmacro -%}


{%- macro naqi_category(aqi) -%}
  (case
    when {{ aqi }} is null then null
    when {{ aqi }} <= 50 then 'Good'
    when {{ aqi }} <= 100 then 'Satisfactory'
    when {{ aqi }} <= 200 then 'Moderate'
    when {{ aqi }} <= 300 then 'Poor'
    when {{ aqi }} <= 400 then 'Very Poor'
    else 'Severe'
  end)
{%- endmacro -%}


{%- macro naqi_min_hours(pollutant) -%}
  (case when {{ pollutant }} in ('o3', 'co') then {{ var('min_hours_8h') }} else {{ var('min_hours_24h') }} end)
{%- endmacro -%}


{%- macro normalise_unit(unit) -%}
  {#- 'µg/m³', 'μg/m³', 'ug/m3' -> 'ug/m3'; lower-case, no superscripts. -#}
  lower(replace(replace(replace(replace(trim({{ unit }}), 'µ', 'u'), 'μ', 'u'), '³', '3'), ' ', ''))
{%- endmacro -%}


{%- macro to_naqi_units(pollutant, value, unit) -%}
  {#- Convert to the unit the NAQI table expects (µg/m³; CO in mg/m³), as ingestion/aqi.py
      to_naqi_units does: ppb/ppm via molecular weight at 25 °C and 1 atm (24.45 L/mol).
      Unknown units give null. -#}
  {%- set mw = {"no2": 46.0055, "so2": 64.066, "o3": 47.9982, "co": 28.010, "nh3": 17.031} -%}
  {%- set u = normalise_unit(unit) -%}
  (case
    when {{ pollutant }} = 'co' then
      case {{ u }}
        when 'mg/m3' then {{ value }}
        when 'ug/m3' then {{ value }} / 1000.0
        when 'ppm' then {{ value }} * {{ mw['co'] }} / 24.45
        when 'ppb' then {{ value }} / 1000.0 * {{ mw['co'] }} / 24.45
      end
    when {{ u }} = 'ug/m3' then {{ value }}
  {%- for pol, w in mw.items() if pol != 'co' %}
    when {{ pollutant }} = '{{ pol }}' and {{ u }} = 'ppb' then {{ value }} * {{ w }} / 24.45
    when {{ pollutant }} = '{{ pol }}' and {{ u }} = 'ppm' then {{ value }} * 1000 * {{ w }} / 24.45
  {%- endfor %}
  end)
{%- endmacro -%}


{%- macro naqi_overall(subindex_cte, keys) -%}
  {#- From a CTE with columns {keys}, parameter, sub_index: overall AQI = highest sub-index, valid only
      with 3+ pollutants including PM2.5 or PM10 (ingestion/aqi.py compute_aqi). Ties for dominant
      pollutant go to the alphabetically first. -#}
  {%- set k = keys | join(', ') -%}
  select
    {% for key in keys %}a.{{ key }}, {% endfor %}
    a.aqi,
    {{ naqi_category('a.aqi') }}              as category,
    d.parameter                               as dominant_pollutant,
    a.pollutants_used,
    a.pollutant_count,
    a.aqi >= 401                              as is_severe,
    {% for p in ['pm25', 'pm10', 'no2', 'so2', 'o3', 'co', 'nh3'] -%}
    a.{{ p }}_subindex{{ ',' if not loop.last }}
    {% endfor %}
  from (
    select {{ k }},
      max(sub_index)                                    as aqi,
      count(*)                                          as pollutant_count,
      string_agg(parameter, ',' order by parameter)     as pollutants_used,
      bool_or(parameter in ('pm25', 'pm10'))            as has_pm,
      {% for p in ['pm25', 'pm10', 'no2', 'so2', 'o3', 'co', 'nh3'] -%}
      max(case when parameter = '{{ p }}' then sub_index end) as {{ p }}_subindex{{ ',' if not loop.last }}
      {% endfor %}
    from {{ subindex_cte }}
    where sub_index is not null
    group by {{ k }}
  ) a
  join (
    select {{ k }}, parameter,
      row_number() over (partition by {{ k }} order by sub_index desc, parameter) as rn
    from {{ subindex_cte }}
    where sub_index is not null
  ) d on {% for key in keys %}d.{{ key }} = a.{{ key }} and {% endfor %}d.rn = 1
  where a.pollutant_count >= 3 and a.has_pm
{%- endmacro -%}
