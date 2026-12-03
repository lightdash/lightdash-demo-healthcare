-- BLS Local Area Unemployment Statistics, via USDA ERS: yearly averages, one row per county and year from 2000.
select
    *,
    year = max(year) over () as is_latest_year,
    date(year, 1, 1) as year_date
from {{ ref('stg_ers_unemployment') }}
where unemployment_rate_pct is not null
