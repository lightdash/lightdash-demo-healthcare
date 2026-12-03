-- CDC PLACES: one row per county and measure, with the crude and age-adjusted prevalence side by side, from the
-- newest release that has the county and measure. A state missing from the newest release's survey (Kentucky and
-- Pennsylvania for most measures in 2025) comes from the release before; survey_year and release say where each
-- figure is from.
with by_release as (
    select
        release,
        fips,
        any_value(state) as state,
        measure_id,
        any_value(measure) as measure,
        any_value(category) as category,
        any_value(year) as survey_year,
        max(if(value_type_id = 'CrdPrv', value, null)) as crude_pct,
        max(if(value_type_id = 'AgeAdjPrv', value, null)) as age_adjusted_pct,
        max(if(value_type_id = 'AgeAdjPrv', low_ci, null)) as age_adjusted_low_ci,
        max(if(value_type_id = 'AgeAdjPrv', high_ci, null)) as age_adjusted_high_ci,
        any_value(total_population) as total_population,
        any_value(adult_population) as adult_population
    from {{ source('raw', 'cdc_places') }}
    group by release, fips, measure_id
),

newest_release as (
    select fips, measure_id, max(release) as release
    from by_release
    where crude_pct is not null or age_adjusted_pct is not null
    group by fips, measure_id
)

select by_release.* except (release), by_release.release
from by_release
inner join newest_release using (fips, measure_id, release)
