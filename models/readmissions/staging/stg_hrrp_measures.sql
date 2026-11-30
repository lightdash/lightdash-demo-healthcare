-- Care Compare names the measures READM-30-AMI-HRRP and so on; the middle part is the condition code.
select
    facility_id,
    regexp_extract(measure_name, r'^READM-30-(.+)-HRRP$') as condition_code,
    -- The payment year is two years after the measurement window closes: discharges to June 2024 set the FY 2026 penalty.
    extract(year from {{ cms_date('end_date') }}) + 2 as fiscal_year,
    {{ cms_number('number_of_discharges') }} as discharges,
    {{ cms_number('predicted_readmission_rate') }} as predicted_readmission_rate,
    {{ cms_number('expected_readmission_rate') }} as expected_readmission_rate,
    {{ cms_number('number_of_readmissions') }} as readmissions,
    {{ cms_date('start_date') }} as period_start,
    {{ cms_date('end_date') }} as period_end
from {{ source('raw', 'hrrp_measures') }}
