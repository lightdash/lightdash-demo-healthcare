-- Census SAHIE: the share of people under 65 without health insurance, one row per county and year from 2014.
select
    *,
    year = max(year) over () as is_latest_year,
    date(year, 1, 1) as year_date,
    ntile(5) over (partition by year order by uninsured_pct) as uninsured_quintile
from {{ ref('stg_sahie') }}
