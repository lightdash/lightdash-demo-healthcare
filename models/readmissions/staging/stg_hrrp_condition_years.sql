select
    fiscal_year,
    ccn as facility_id,
    condition as condition_code,
    eligible_discharges,
    excess_readmission_ratio,
    peer_group_median_ratio,
    penalty_indicator = 'Y' as is_penalised,
    drg_payment_ratio
from {{ source('raw', 'hrrp_condition_years') }}
