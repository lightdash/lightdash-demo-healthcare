-- One row per county or county equivalent: the 2020 list, plus Connecticut's nine planning regions (2022 onwards).
-- name_key is the name in capitals with the kind of area and punctuation taken out, for matching the county names
-- hospitals list.
select
    fips,
    state,
    state_fips,
    county_name,
    concat(county_name, ', ', state) as county,
    boundary_vintage,
    regexp_replace(
        regexp_replace(
            regexp_replace(upper(regexp_replace(normalize(county_name, NFD), r'\pM', '')), r'\b(COUNTY|PARISH|BOROUGH|CENSUS AREA|CITY AND BOROUGH|MUNICIPALITY|MUNICIPIO|PLANNING REGION)\b', ''),
            r'\bSAINT\b', 'ST'
        ),
        r'[^A-Z]', ''
    ) as name_key,
    ends_with(county_name, ' city') as is_independent_city
from {{ source('raw', 'census_counties') }}
