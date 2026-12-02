select
    c.city,
    c.state,
    c.lat,
    c.lon,
    c.must_have,
    count(s.location_id) as station_count
from {{ ref('cities') }} c
join {{ ref('stg_stations') }} s using (city)
group by 1, 2, 3, 4, 5
