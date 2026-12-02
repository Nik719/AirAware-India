select
    s.location_id,
    regexp_replace(s.name, '\s+-\s+[A-Za-z ]+$', '')  as station_name,
    s.name                                             as station_label,
    s.city,
    c.state,
    s.lat,
    s.lon,
    s.parameters,
    s.last_seen
from {{ source('raw', 'stations') }} s
left join {{ ref('cities') }} c on c.city = s.city
