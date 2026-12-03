-- One row per hospital and calendar year from 2013: what Original Medicare paid it for inpatient stays, and a rough
-- dollar figure for that year's readmission penalty.
--
-- The penalty figure multiplies the hospital's Medicare inpatient payments in calendar year N by its readmission
-- penalty for federal fiscal year N (October N-1 to September N, so nine of the twelve months overlap). CMS applies
-- the penalty to "all Medicare fee-for-service base operating diagnosis-related group payments during the FY", which
-- leaves out outlier, teaching (IME), low-income (DSH) and capital payments that are in the Medicare payments here,
-- so the figure is an upper estimate. Years before FY 2019, the first year loaded, have no penalty figure.
with years as (
    select * from {{ ref('stg_inpatient_hospital_years') }}
),

penalties as (
    select facility_id, fiscal_year as year, (1 - payment_adjustment_factor) as penalty_share
    from {{ ref('stg_hrrp_hospital_years') }}
)

select
    years.hospital_year_id,
    years.year,
    date(years.year, 1, 1) as year_date,
    years.year = max(years.year) over () as is_latest_year,
    years.facility_id,
    coalesce(hospitals.hospital, concat(initcap(years.name_as_published), ' (', years.city, ', ', years.state, ')')) as hospital,
    years.state,
    years.patients,
    years.discharges,
    years.days_in_hospital,
    years.charges,
    years.total_payments,
    years.medicare_payments,
    years.average_risk_score,
    penalties.penalty_share is not null as in_readmissions_programme,
    if(penalties.penalty_share is null, null, round(years.medicare_payments * penalties.penalty_share, 0))
        as estimated_readmission_penalty
from years
left join penalties using (facility_id, year)
left join {{ ref('dim_hospitals') }} as hospitals using (facility_id)
