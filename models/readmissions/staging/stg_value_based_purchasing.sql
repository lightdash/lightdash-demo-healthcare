select
    facility_id,
    safe_cast(fiscal_year as int64) as fiscal_year,
    {{ cms_number('weighted_normalized_clinical_outcomes_domain_score') }} as clinical_outcomes_score,
    {{ cms_number('weighted_person_and_community_engagement_domain_score') }} as patient_experience_score,
    {{ cms_number('weighted_safety_domain_score') }} as safety_score,
    {{ cms_number('weighted_efficiency_and_cost_reduction_domain_score') }} as efficiency_score,
    {{ cms_number('total_performance_score') }} as total_performance_score
from {{ source('raw', 'value_based_purchasing') }}
