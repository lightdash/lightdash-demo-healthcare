-- County Health Rankings & Roadmaps: one row per county with the deaths and access-to-care measures side by side, for
-- joining to hospitals. Licence: personal or non-profit use only without CHR&R's written consent; included by
-- decision of 2026-12-03.
with wide as (
    select
        fips,
        max(release_year) as release_year,
        max(if(measure_code = 'v147', value, null)) as life_expectancy,
        max(if(measure_code = 'v001', value, null)) as premature_death_ypll,
        max(if(measure_code = 'v127', value, null)) as premature_deaths_per_100k,
        max(if(measure_code = 'v138', value, null)) as overdose_deaths_per_100k,
        max(if(measure_code = 'v005', value, null)) as preventable_stays_per_100k,
        max(if(measure_code = 'v004', value, null)) as primary_care_physicians_per_100k,
        max(if(measure_code = 'v088', value, null)) as dentists_per_100k,
        max(if(measure_code = 'v062', value, null)) as mental_health_providers_per_100k,
        max(if(measure_code = 'v155', value, null)) as flu_vaccinated_pct
    from {{ ref('fct_county_rankings') }}
    group by fips
)

select
    *,
    if(life_expectancy is null, null, ntile(5) over (partition by life_expectancy is null order by life_expectancy)) as life_expectancy_quintile,
    if(preventable_stays_per_100k is null, null, ntile(5) over (partition by preventable_stays_per_100k is null order by preventable_stays_per_100k)) as preventable_stays_quintile,
    if(primary_care_physicians_per_100k is null, null, ntile(5) over (partition by primary_care_physicians_per_100k is null order by primary_care_physicians_per_100k)) as primary_care_quintile
from wide
