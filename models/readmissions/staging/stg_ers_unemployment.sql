-- USDA ERS (from BLS Local Area Unemployment Statistics): one row per county and year from 2000.
with attributes as (
    select
        fips,
        regexp_extract(attribute, r'^(.*)_\d{4}$') as attribute,
        cast(regexp_extract(attribute, r'_(\d{4})$') as int64) as year,
        value
    from {{ source('raw', 'ers_unemployment') }}
    where not ends_with(fips, '000')
)

select
    concat(fips, '-', cast(year as string)) as county_year_id,
    fips,
    year,
    max(if(attribute = 'Civilian_labor_force', value, null)) as labour_force,
    max(if(attribute = 'Employed', value, null)) as employed,
    max(if(attribute = 'Unemployed', value, null)) as unemployed,
    max(if(attribute = 'Unemployment_rate', value, null)) as unemployment_rate_pct
from attributes
where attribute in ('Civilian_labor_force', 'Employed', 'Unemployed', 'Unemployment_rate')
group by fips, year
