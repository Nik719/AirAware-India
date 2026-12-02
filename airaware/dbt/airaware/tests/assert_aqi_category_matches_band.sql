-- Category must match the CPCB band of the AQI value (checked against a band table,
-- independently of the naqi_category macro).
with bands(lo, hi, category) as (
    values (0, 50, 'Good'), (51, 100, 'Satisfactory'), (101, 200, 'Moderate'),
           (201, 300, 'Poor'), (301, 400, 'Very Poor'), (401, 500, 'Severe')
),
facts as (
    select 'hourly' as grain, city, hour::text as at, aqi, category from {{ ref('fct_city_aqi_hourly') }}
    union all
    select 'daily', city, date_ist::text, aqi, category from {{ ref('fct_city_aqi_daily') }}
)
select f.*
from facts f
left join bands b on f.aqi between b.lo and b.hi
where b.category is distinct from f.category
