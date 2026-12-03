-- CMS Medicare Geographic Variation: Original Medicare spending and hospital use, one row per county and year from 2014.
select
    *,
    year = max(year) over () as is_latest_year,
    date(year, 1, 1) as year_date,
    ntile(5) over (partition by year order by standardised_spending_per_person) as spending_quintile
from {{ ref('stg_geographic_variation') }}
