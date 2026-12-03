-- CMS Medicare Inpatient Hospitals by Provider: one row per calendar year and hospital, all its Original Medicare
-- inpatient (IPPS) discharges. CMS leaves the totals blank for a handful of very small hospitals.
select
    concat(rndrng_prvdr_ccn, '-', data_year) as hospital_year_id,
    cast(data_year as int64) as year,
    rndrng_prvdr_ccn as facility_id,
    rndrng_prvdr_org_name as name_as_published,
    initcap(rndrng_prvdr_city) as city,
    rndrng_prvdr_state_abrvtn as state,
    safe_cast(tot_benes as int64) as patients,
    cast(tot_dschrgs as int64) as discharges,
    safe_cast(tot_days as int64) as days_in_hospital,
    safe_cast(tot_submtd_cvrd_chrg as float64) as charges,
    safe_cast(tot_pymt_amt as float64) as total_payments,
    safe_cast(tot_mdcr_pymt_amt as float64) as medicare_payments,
    safe_cast(bene_avg_risk_scre as float64) as average_risk_score
from {{ source('raw', 'cms_inpatient_by_provider') }}
