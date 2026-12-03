-- CDC PLACES: one row per county with the age-adjusted share of adults for the measures that matter most to hospitals,
-- side by side, and the county's fifth for the chronic conditions behind readmissions. Joins hospitals to the health
-- of the county they are in.
{% set measures = {
    'COPD': 'copd', 'CHD': 'heart_disease', 'DIABETES': 'diabetes', 'STROKE': 'stroke', 'BPHIGH': 'high_blood_pressure',
    'CASTHMA': 'asthma', 'OBESITY': 'obesity', 'CSMOKING': 'smoking', 'DEPRESSION': 'depression', 'LPA': 'inactivity',
    'ACCESS2': 'uninsured_18_64', 'CHECKUP': 'routine_checkup', 'GHLTH': 'fair_or_poor_health', 'MHLTH': 'mental_distress',
    'BINGE': 'binge_drinking', 'FOODINSECU': 'food_insecurity', 'HOUSINSECU': 'housing_insecurity',
    'LACKTRPT': 'no_reliable_transport', 'LONELINESS': 'loneliness', 'DISABILITY': 'disability'
} %}
with wide as (
    select
        fips,
        {% for id, name in measures.items() %}
        max(if(measure_id = '{{ id }}', age_adjusted_pct, null)) as {{ name }}_pct,
        {% endfor %}
        max(survey_year) as survey_year
    from {{ ref('stg_places') }}
    group by fips
)

select
    *,
    ntile(5) over (order by copd_pct) as copd_quintile,
    ntile(5) over (order by heart_disease_pct) as heart_disease_quintile,
    ntile(5) over (order by diabetes_pct) as diabetes_quintile,
    ntile(5) over (order by (copd_pct + heart_disease_pct + diabetes_pct)) as chronic_illness_quintile
from wide
