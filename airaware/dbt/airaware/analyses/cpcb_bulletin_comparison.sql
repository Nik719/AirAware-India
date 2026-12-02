-- Our AQI as CPCB's daily bulletin defines it: the 24 h window ending 4 PM IST (10:30 UTC).
-- The hour bucket 10:00 UTC covers readings up to 16:29 IST. Compare `aqi` with the bulletin's
-- city AQI (https://cpcb.nic.in/upload/Downloads/AQI_Bulletin_YYYYMMDD.pdf).
-- Expect gaps: CPCB averages every station in a city, we use up to 3 OpenAQ stations.
select
    city,
    (hour at time zone 'Asia/Kolkata')::date as bulletin_date,
    aqi,
    category,
    dominant_pollutant,
    pollutants_used
from {{ ref('fct_city_aqi_hourly') }}
where extract(hour from hour) = 10
  and city in ('Delhi', 'Patna', 'Mumbai', 'Kolkata', 'Lucknow')
  and (hour at time zone 'Asia/Kolkata')::date in ('2026-11-28', '2026-11-25', '2026-11-20', '2026-11-08')
order by bulletin_date desc, city
