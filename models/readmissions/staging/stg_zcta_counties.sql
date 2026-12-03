-- One row per ZIP code area: the county holding most of its land.
select zcta, fips
from {{ source('raw', 'census_zcta_counties') }}
qualify row_number() over (partition by zcta order by land_area_shared_m2 desc, fips) = 1
