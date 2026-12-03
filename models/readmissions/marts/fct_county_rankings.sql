-- County Health Rankings & Roadmaps: one row per county and measure not covered by the federal sources, with a plain
-- label, its group and its value in the unit people read (percentages as 0 to 100, providers per 100,000 people).
-- Licence: personal or non-profit use only without CHR&R's written consent; included by decision of 2026-12-03.
select
    rankings.county_measure_id,
    rankings.fips,
    rankings.release_year,
    rankings.measure_code,
    measures.label as measure,
    measures.measure_group,
    measures.unit,
    measures.better_when,
    measures.sort_order,
    rankings.raw_value * measures.multiplier as value,
    rankings.ci_low * measures.multiplier as ci_low,
    rankings.ci_high * measures.multiplier as ci_high,
    rankings.numerator,
    rankings.denominator,
    rankings.flag
from {{ ref('stg_county_rankings') }} as rankings
inner join {{ ref('county_rankings_measures') }} as measures using (measure_code)
