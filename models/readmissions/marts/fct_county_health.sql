-- CDC PLACES: one row per county and health measure, from the newest release. The age-adjusted share is the one to
-- compare counties by; the crude share is the actual share of the county's adults.
select
    concat(fips, '-', measure_id) as county_measure_id,
    fips,
    measure_id,
    measure,
    category,
    survey_year,
    crude_pct,
    age_adjusted_pct,
    age_adjusted_low_ci,
    age_adjusted_high_ci,
    adult_population,
    crude_pct / 100 * adult_population as adults_with_it,
    ntile(5) over (partition by measure_id order by age_adjusted_pct) as age_adjusted_quintile
from {{ ref('stg_places') }}
where age_adjusted_pct is not null or crude_pct is not null
