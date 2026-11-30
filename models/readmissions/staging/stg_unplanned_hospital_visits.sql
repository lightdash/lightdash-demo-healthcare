select
    facility_id,
    measure_id,
    measure_name as published_measure_name,
    nullif(compared_to_national, 'Not Available') as compared_to_national,
    {{ cms_number('denominator') }} as denominator,
    {{ cms_number('score') }} as score,
    {{ cms_number('lower_estimate') }} as lower_estimate,
    {{ cms_number('higher_estimate') }} as higher_estimate,
    {{ cms_date('start_date') }} as period_start,
    {{ cms_date('end_date') }} as period_end
from {{ source('raw', 'unplanned_hospital_visits') }}
