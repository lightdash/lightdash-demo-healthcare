-- One row per Connecticut town: the planning region it lies in.
select upper(town) as town_key, fips
from {{ source('raw', 'census_ct_towns') }}
