-- One row per hospital and fiscal year in the Hospital-Acquired Condition Reduction Program: its safety and infection
-- scores and whether Medicare cut its payments by 1% for being among the worst quarter of hospitals.
select
    concat(facility_id, '-', cast(fiscal_year as string)) as hospital_year_id,
    facility_id,
    fiscal_year,
    concat('FY ', cast(fiscal_year as string)) as fiscal_year_label,
    fiscal_year = max(fiscal_year) over () as is_latest_year,
    psi_90,
    clabsi_sir,
    cauti_sir,
    ssi_sir,
    cdi_sir,
    mrsa_sir,
    total_hac_score,
    is_penalised,
    case is_penalised when true then 'Cut by 1%' when false then 'No cut' else 'Not scored' end as penalty_label,
    if(is_penalised, 1.0, if(is_penalised is null, null, 0.0)) as penalty_pct
from {{ ref('stg_hac_reduction_program') }}
where fiscal_year is not null
