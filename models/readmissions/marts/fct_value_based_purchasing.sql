-- One row per hospital and fiscal year in the Hospital Value-Based Purchasing Program: its Total Performance Score
-- out of 100 and the four parts it is added up from.
with scored as (
    select * from {{ ref('stg_value_based_purchasing') }}
    where fiscal_year is not null and total_performance_score is not null
)

select
    concat(facility_id, '-', cast(fiscal_year as string)) as hospital_year_id,
    facility_id,
    fiscal_year,
    concat('FY ', cast(fiscal_year as string)) as fiscal_year_label,
    fiscal_year = max(fiscal_year) over () as is_latest_year,
    clinical_outcomes_score,
    patient_experience_score,
    safety_score,
    efficiency_score,
    total_performance_score,
    -- Quarters of the hospitals scored that year, so each holds about the same number of hospitals.
    case ntile(4) over (partition by fiscal_year order by total_performance_score)
        when 1 then '1. Lowest quarter'
        when 2 then '2. Second quarter'
        when 3 then '3. Third quarter'
        else '4. Highest quarter'
    end as score_quarter
from scored
