-- CMS Medicare Inpatient Hospitals by Provider and Service: one row per calendar year, hospital and diagnosis related
-- group (DRG). CMS publishes averages per discharge; the totals are the average times the discharges. DRGs with 10 or
-- fewer discharges at a hospital are left out by CMS, so these rows do not add up to the hospital's total.
select
    concat(rndrng_prvdr_ccn, '-', data_year, '-', drg_cd) as hospital_year_drg_id,
    concat(rndrng_prvdr_ccn, '-', data_year) as hospital_year_id,
    cast(data_year as int64) as year,
    rndrng_prvdr_ccn as facility_id,
    rndrng_prvdr_state_abrvtn as state,
    drg_cd as drg_code,
    initcap(drg_desc) as drg_description,
    cast(tot_dschrgs as int64) as discharges,
    cast(avg_submtd_cvrd_chrg as float64) as average_charge,
    cast(avg_tot_pymt_amt as float64) as average_total_payment,
    cast(avg_mdcr_pymt_amt as float64) as average_medicare_payment
from {{ source('raw', 'cms_inpatient_by_provider_service') }}
