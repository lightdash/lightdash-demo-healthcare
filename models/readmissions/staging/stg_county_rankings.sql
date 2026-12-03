-- County Health Rankings & Roadmaps: one row per county and measure. National and state rows are left out.
select
    concat(fips, '-', measure_code) as county_measure_id,
    fips,
    state,
    county_name,
    release_year,
    measure_code,
    measure,
    raw_value,
    numerator,
    denominator,
    ci_low,
    ci_high,
    nullif(flag, '') as flag
from {{ source('raw', 'chr_rankings') }}
where not ends_with(fips, '000')
