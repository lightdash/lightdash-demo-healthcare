-- Fails when fewer than 99.5% of Care Compare hospitals are placed in a county, or fewer than 97% by the county name
-- CMS gives. A drop means CMS changed how it writes county names, or the Census lists moved.
with match_rate as (
    select
        count(*) as hospitals,
        countif(county_fips is not null and county_fips_2022 is not null) as placed,
        countif(county_match_method = 'County name') as placed_by_name
    from {{ ref('dim_hospitals') }}
)

select *
from match_rate
where placed < 0.995 * hospitals or placed_by_name < 0.97 * hospitals
