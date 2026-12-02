-- The SQL sub-index and category must equal ingestion/aqi.py for every seeded case.
select
    pollutant,
    concentration,
    expected_subindex,
    {{ naqi_subindex('pollutant', 'concentration') }} as sql_subindex,
    expected_category,
    {{ naqi_category(naqi_subindex('pollutant', 'concentration')) }} as sql_category
from {{ ref('naqi_parity_cases') }}
where {{ naqi_subindex('pollutant', 'concentration') }} is distinct from expected_subindex
   or {{ naqi_category(naqi_subindex('pollutant', 'concentration')) }} is distinct from expected_category
