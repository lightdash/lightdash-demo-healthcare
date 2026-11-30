select
    facility_id,
    facility_name,
    address,
    city_town as city,
    state,
    zip_code,
    county_parish as county,
    hospital_type,
    hospital_ownership,
    emergency_services = 'Yes' as has_emergency_services,
    safe_cast(hospital_overall_rating as int64) as overall_rating
from {{ source('raw', 'hospital_general_information') }}
