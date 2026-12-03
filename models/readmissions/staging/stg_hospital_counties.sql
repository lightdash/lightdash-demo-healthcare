-- One row per hospital on Care Compare: the county it is in, as a FIPS code.
-- CMS lists a county name, not a code. The name is matched to the Census county list within the hospital's state.
-- Where it does not match (a misspelling such as JEFFRSON DAVIS, or THE DISTRICT for Washington DC) the county
-- holding most of the hospital's ZIP code's land is used. One exception: CMS names the county, not the independent
-- city, for hospitals in cities such as St. Louis, so when the ZIP code lies in an independent city whose name is
-- the hospital's town, the city is used.
-- A state with one county (Washington DC) needs no match. Names are compared without accents (Mayagüez).
-- county_fips uses the 2020 counties. county_fips_2022 differs only in Connecticut, where it is the planning region
-- (the county equivalent from 2022), found from the hospital's town.
with hospitals as (
    select
        facility_id,
        state,
        upper(city_town) as town_key,
        substr(zip_code, 1, 5) as zip5,
        regexp_replace(
            regexp_replace(
                regexp_replace(upper(regexp_replace(normalize(county_parish, NFD), r'\pM', '')), r'\b(COUNTY|PARISH|BOROUGH|CENSUS AREA|CITY AND BOROUGH|MUNICIPALITY|MUNICIPIO)\b', ''),
                r'\bSAINT\b', 'ST'
            ),
            r'[^A-Z]', ''
        ) as name_key,
        regexp_replace(regexp_replace(upper(city_town), r'\bSAINT\b', 'ST'), r'[^A-Z]', '') as town_name_key
    from {{ source('raw', 'hospital_general_information') }}
),

counties_2020 as (
    select * from {{ ref('stg_counties') }} where boundary_vintage = '2020'
),

single_county_states as (
    select state, any_value(fips) as fips
    from counties_2020
    group by state
    having count(*) = 1
),

-- Connecticut hospitals list a village for a few towns: Stafford Springs is in Stafford, Mansfield Center in
-- Mansfield, Willimantic in Windham.
ct_towns as (
    select
        hospitals.facility_id,
        any_value(towns.fips) as fips
    from hospitals
    inner join {{ ref('stg_ct_towns') }} as towns
        on hospitals.state = 'CT'
        and (
            towns.town_key = hospitals.town_key
            or starts_with(hospitals.town_key, concat(towns.town_key, ' '))
            or (hospitals.town_key = 'WILLIMANTIC' and towns.town_key = 'WINDHAM')
        )
    group by hospitals.facility_id
),

matched as (
    select
        hospitals.facility_id,
        hospitals.state,
        hospitals.town_key,
        coalesce(by_name.fips, single.fips) as name_fips,
        by_zip.fips as zip_fips,
        zip_county.is_independent_city and zip_county.state = hospitals.state
            and regexp_replace(zip_county.name_key, r'CITY$', '') = hospitals.town_name_key as zip_is_the_towns_city
    from hospitals
    left join counties_2020 as by_name
        on by_name.state = hospitals.state and by_name.name_key = hospitals.name_key
    left join single_county_states as single
        on single.state = hospitals.state
    left join {{ ref('stg_zcta_counties') }} as by_zip
        on by_zip.zcta = hospitals.zip5
    left join counties_2020 as zip_county
        on zip_county.fips = by_zip.fips
)

select
    matched.facility_id,
    case
        when matched.zip_is_the_towns_city then matched.zip_fips
        else coalesce(matched.name_fips, matched.zip_fips)
    end as county_fips,
    case
        when matched.state = 'CT' then ct_towns.fips
        when matched.zip_is_the_towns_city then matched.zip_fips
        else coalesce(matched.name_fips, matched.zip_fips)
    end as county_fips_2022,
    case
        when matched.zip_is_the_towns_city then 'ZIP code (independent city)'
        when matched.name_fips is not null then 'County name'
        when matched.zip_fips is not null then 'ZIP code'
        else 'Not placed'
    end as county_match_method
from matched
left join ct_towns using (facility_id)
