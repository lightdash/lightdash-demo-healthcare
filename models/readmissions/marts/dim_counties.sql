-- One row per US county or county equivalent, the hub every county table joins through.
-- Connecticut appears twice over: its eight counties (2020) and its nine planning regions (2022 onwards), because
-- publishers switched at different times. boundary_vintage says which a row is.
-- population is CDC PLACES' total for the county, or County Health Rankings' where PLACES has none.
with places_population as (
    select fips, any_value(total_population) as population
    from {{ ref('stg_places') }}
    group by fips
),

rankings_population as (
    select fips, raw_value as population
    from {{ ref('stg_county_rankings') }}
    where measure_code = 'v051'
),

hospitals as (
    select county_fips as fips, count(*) as hospitals
    from {{ ref('stg_hospital_counties') }}
    group by 1
)

select
    counties.fips,
    counties.county,
    counties.county_name,
    counties.state,
    counties.boundary_vintage,
    cast(coalesce(places_population.population, rankings_population.population) as int64) as population,
    profile.rural_urban_code,
    case
        when profile.rural_urban_code between 1 and 3 then 'Metro'
        when profile.rural_urban_code between 4 and 9 then 'Rural'
    end as metro_or_rural,
    case profile.rural_urban_code
        when 1 then '1. Metro, 1 million people or more'
        when 2 then '2. Metro, 250,000 to 1 million'
        when 3 then '3. Metro, under 250,000'
        when 4 then '4. Rural, 20,000+ in towns, next to a metro area'
        when 5 then '5. Rural, 20,000+ in towns, not next to a metro area'
        when 6 then '6. Rural, 5,000 to 20,000 in towns, next to a metro area'
        when 7 then '7. Rural, 5,000 to 20,000 in towns, not next to a metro area'
        when 8 then '8. Rural, under 5,000 in towns, next to a metro area'
        when 9 then '9. Rural, under 5,000 in towns, not next to a metro area'
    end as rural_urban_label,
    profile.bachelors_or_higher_pct,
    profile.no_high_school_diploma_pct,
    coalesce(hospitals.hospitals, 0) as hospitals
from {{ ref('stg_counties') }} as counties
left join places_population using (fips)
left join rankings_population using (fips)
left join {{ ref('stg_ers_county_profile') }} as profile using (fips)
left join hospitals using (fips)
