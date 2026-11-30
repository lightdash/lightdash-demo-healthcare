-- One row per hospital and measure, for the measures in the catalogue: the hospital's score next to the average
-- hospital in the country and in its state, and where it ranks.
with scores as (
    select facility_id, measure_id, score, denominator, compared_to_national, period_start, period_end
    from {{ ref('stg_unplanned_hospital_visits') }}
    union all
    select facility_id, measure_id, score, denominator, compared_to_national, period_start, period_end
    from {{ ref('stg_complications_and_deaths') }}
    union all
    select facility_id, measure_id, score, denominator, cast(null as string), period_start, period_end
    from {{ ref('stg_timely_and_effective_care') }}
    union all
    select facility_id, measure_id, score, denominator, cast(null as string), period_start, period_end
    from {{ ref('stg_patient_survey') }}
    union all
    select facility_id, measure_id, score, cast(null as float64), cast(null as string), period_start, period_end
    from {{ ref('stg_medicare_spending_per_patient') }}
),

measured as (
    select
        hospitals.facility_id,
        hospitals.hospital,
        hospitals.state,
        hospitals.hospital_type,
        hospitals.ownership_group,
        hospitals.overall_rating,
        hospitals.in_readmissions_programme,
        catalogue.measure_id,
        catalogue.measure,
        catalogue.measure_group,
        catalogue.unit,
        catalogue.better_when,
        catalogue.sort_order,
        scores.score,
        scores.denominator,
        scores.period_start,
        scores.period_end,
        case
            when lower(scores.compared_to_national) like 'better%' then 'Better than the national figure'
            when lower(scores.compared_to_national) like 'worse%' then 'Worse than the national figure'
            when lower(scores.compared_to_national) like 'no different%' then 'No different from the national figure'
            when lower(scores.compared_to_national) like 'number of cases too small%' then 'Too few cases to say'
        end as cms_comparison
    from scores
    inner join {{ ref('measure_catalogue') }} catalogue using (measure_id)
    inner join {{ ref('dim_hospitals') }} hospitals using (facility_id)
    where scores.score is not null
)

select
    measured.*,
    avg(score) over (partition by measure_id) as national_average,
    avg(score) over (partition by measure_id, state) as state_average,
    count(*) over (partition by measure_id) as hospitals_measured,
    -- The share of measured hospitals this one does better than, so 90 always means "near the top" whichever way the measure runs.
    round(100 * percent_rank() over (
        partition by measure_id
        order by if(better_when = 'Lower', -score, score)
    ), 0) as better_than_pct_of_hospitals,
    if(better_when = 'Lower', score < avg(score) over (partition by measure_id), score > avg(score) over (partition by measure_id)) as is_better_than_average
from measured
