-- Census SAIPE: one row per county and year. State and national rows are left out.
select
    concat(fips, '-', cast(year as string)) as county_year_id,
    fips,
    year,
    state,
    area_name,
    people_in_poverty,
    poverty_pct,
    children_in_poverty,
    child_poverty_pct,
    median_household_income
from {{ source('raw', 'census_saipe') }}
where county_fips != '000' and state_fips != '00'
