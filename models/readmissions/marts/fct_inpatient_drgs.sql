-- One row per hospital, calendar year and diagnosis related group (DRG) from 2013: Medicare discharges and payments.
-- condition_group names the DRGs closest to the conditions the readmissions programme measures, so they can be picked
-- out. They are a guide, not the programme's own groups: CMS picks its patients by diagnosis, so its pneumonia group
-- also takes in aspiration pneumonia and sepsis with pneumonia, and its heart attack group includes stents (PCI).
-- Hip and knee replacement is DRGs 469 and 470 only: the programme measures planned operations, and from October
-- 2023 replacements after a broken hip have their own DRGs (521 and 522).
select
    drgs.hospital_year_drg_id,
    drgs.hospital_year_id,
    drgs.year,
    date(drgs.year, 1, 1) as year_date,
    drgs.facility_id,
    drgs.state,
    drgs.drg_code,
    concat(drgs.drg_code, ' ', drgs.drg_description) as drg,
    case
        when drgs.drg_code in ('291', '292', '293') then 'Heart failure'
        when drgs.drg_code in ('193', '194', '195') then 'Pneumonia (simple)'
        when drgs.drg_code in ('190', '191', '192') then 'COPD'
        when drgs.drg_code in ('280', '281', '282') then 'Heart attack (no procedure)'
        when drgs.drg_code in ('231', '232', '233', '234', '235', '236') then 'Heart bypass surgery'
        when drgs.drg_code in ('469', '470') then 'Hip or knee replacement'
        else 'Other'
    end as condition_group,
    drgs.discharges,
    drgs.average_charge * drgs.discharges as charges,
    drgs.average_total_payment * drgs.discharges as total_payments,
    drgs.average_medicare_payment * drgs.discharges as medicare_payments
from {{ ref('stg_inpatient_drgs') }} as drgs
