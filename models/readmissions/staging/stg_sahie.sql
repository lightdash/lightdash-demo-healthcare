-- Census SAHIE: one row per county and year, for people under 65 (the ages Medicare does not cover).
select
    concat(fips, '-', cast(year as string)) as county_year_id,
    fips,
    year,
    people as people_under_65,
    uninsured,
    uninsured_pct,
    uninsured_pct_moe
from {{ source('raw', 'census_sahie') }}
where geography = 'County' and age_group_id = '0'
