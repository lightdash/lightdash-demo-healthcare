-- CMS Medicare Geographic Variation: one row per county and year, Original Medicare. CMS writes NA or * for
-- suppressed figures, which become nulls. The unknown-county rows (codes ending 999 or 000) are left out.
select
    concat(bene_geo_cd, '-', year) as county_year_id,
    bene_geo_cd as fips,
    cast(year as int64) as year,
    safe_cast(benes_total_cnt as int64) as medicare_people,
    safe_cast(benes_om_cnt as int64) as original_medicare_people,
    safe_cast(ma_prtcptn_rate as float64) * 100 as medicare_advantage_pct,
    safe_cast(bene_avg_age as float64) as average_age,
    safe_cast(bene_dual_pct as float64) * 100 as dual_eligible_pct,
    safe_cast(tot_mdcr_pymt_pc as float64) as spending_per_person,
    safe_cast(tot_mdcr_stdzd_pymt_pc as float64) as standardised_spending_per_person,
    safe_cast(ip_mdcr_stdzd_pymt_pc as float64) as standardised_inpatient_spending_per_person,
    safe_cast(ip_cvrd_stays_per_1000_benes as float64) as inpatient_stays_per_1000,
    safe_cast(acute_hosp_readmsn_cnt as int64) as readmissions,
    safe_cast(acute_hosp_readmsn_pct as float64) * 100 as readmission_rate_pct,
    safe_cast(er_visits_per_1000_benes as float64) as emergency_visits_per_1000
from {{ source('raw', 'cms_geographic_variation') }}
where bene_geo_lvl = 'County' and bene_age_lvl = 'All' and regexp_contains(bene_geo_cd, r'^\d{5}$')
  and not ends_with(bene_geo_cd, '999') and not ends_with(bene_geo_cd, '000')
