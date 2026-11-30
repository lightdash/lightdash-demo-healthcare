select
    facility_id,
    measure_id,
    measure_name as published_measure_name,
    {{ cms_number('score') }} as score,
    {{ cms_number('sample') }} as denominator,
    {{ cms_date('start_date') }} as period_start,
    {{ cms_date('end_date') }} as period_end
from {{ source('raw', 'timely_and_effective_care') }}
