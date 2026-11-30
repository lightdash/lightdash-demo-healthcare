-- One row per hospital, fiscal year and condition: the excess readmission ratio that the penalty is worked out from.
with conditions as (
    select * from {{ ref('stg_hrrp_condition_years') }}
),

penalties as (
    select fiscal_year, facility_id, hospital, state, ownership_group, overall_rating, peer_group, peer_group_label,
           fiscal_year_date, fiscal_year_label, is_latest_year
    from {{ ref('fct_readmission_penalties') }}
),

rates as (
    select * from {{ ref('stg_hrrp_measures') }}
)

select
    conditions.fiscal_year,
    penalties.fiscal_year_date,
    penalties.fiscal_year_label,
    penalties.is_latest_year,
    conditions.facility_id,
    penalties.hospital,
    penalties.state,
    penalties.ownership_group,
    penalties.overall_rating,
    penalties.peer_group,
    penalties.peer_group_label,
    conditions.condition_code,
    case conditions.condition_code
        when 'AMI' then 'Heart attack'
        when 'HF' then 'Heart failure'
        when 'PN' then 'Pneumonia'
        when 'COPD' then 'COPD'
        when 'CABG' then 'Heart bypass surgery'
        when 'HIP-KNEE' then 'Hip or knee replacement'
    end as condition,
    conditions.eligible_discharges,
    -- CMS leaves a condition out of the penalty when a hospital has fewer than 25 cases.
    coalesce(conditions.eligible_discharges >= 25, false) as has_enough_cases,
    conditions.excess_readmission_ratio,
    conditions.peer_group_median_ratio,
    conditions.excess_readmission_ratio - conditions.peer_group_median_ratio as ratio_above_peer_median,
    conditions.is_penalised,
    conditions.drg_payment_ratio * 100 as share_of_payments_pct,
    rates.predicted_readmission_rate,
    rates.expected_readmission_rate,
    rates.readmissions
from conditions
inner join penalties using (fiscal_year, facility_id)
left join rates using (fiscal_year, facility_id, condition_code)
