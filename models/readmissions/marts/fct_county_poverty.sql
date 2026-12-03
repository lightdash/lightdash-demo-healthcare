-- Census SAIPE: poverty and median household income, one row per county and year from 2014.
select
    *,
    year = max(year) over () as is_latest_year,
    date(year, 1, 1) as year_date,
    ntile(5) over (partition by year order by poverty_pct) as poverty_quintile
from {{ ref('stg_saipe') }}
