select
    fiscal_year,
    ccn as facility_id,
    payment_adjustment_factor,
    dual_proportion,
    peer_group,
    neutrality_modifier
from {{ source('raw', 'hrrp_hospital_years') }}
