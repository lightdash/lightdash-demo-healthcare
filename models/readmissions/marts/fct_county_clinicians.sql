-- Medicare-enrolled clinicians practising in each county, one row per county, by group of specialty and per 100,000
-- people. A ZIP code is placed in the county holding most of its land; a clinician with addresses in two ZIP codes is
-- counted in both.
with by_county as (
    select
        zctas.fips,
        sum(clinicians.clinicians) as clinicians,
        sum(if(clinicians.specialty_group = 'Primary care doctors', clinicians.clinicians, 0)) as primary_care_doctors,
        sum(if(clinicians.specialty_group = 'Nurse practitioners and physician assistants', clinicians.clinicians, 0)) as nurse_practitioners_and_physician_assistants,
        sum(if(clinicians.specialty_group = 'Mental health professionals', clinicians.clinicians, 0)) as mental_health_professionals,
        sum(if(clinicians.specialty_group = 'Hospital and emergency doctors', clinicians.clinicians, 0)) as hospital_and_emergency_doctors
    from {{ ref('stg_clinicians') }} as clinicians
    inner join {{ ref('stg_zcta_counties') }} as zctas
        on zctas.zcta = clinicians.zip5
    group by zctas.fips
),

counties as (
    select fips, population
    from {{ ref('dim_counties') }}
    where boundary_vintage = '2020' and population > 0
)

select
    counties.fips,
    counties.population,
    coalesce(by_county.clinicians, 0) as clinicians,
    coalesce(by_county.primary_care_doctors, 0) as primary_care_doctors,
    coalesce(by_county.nurse_practitioners_and_physician_assistants, 0) as nurse_practitioners_and_physician_assistants,
    coalesce(by_county.mental_health_professionals, 0) as mental_health_professionals,
    coalesce(by_county.hospital_and_emergency_doctors, 0) as hospital_and_emergency_doctors,
    100000 * coalesce(by_county.primary_care_doctors, 0) / counties.population as primary_care_doctors_per_100k,
    100000 * coalesce(by_county.nurse_practitioners_and_physician_assistants, 0) / counties.population as nurse_practitioners_and_physician_assistants_per_100k,
    100000 * coalesce(by_county.mental_health_professionals, 0) / counties.population as mental_health_professionals_per_100k,
    ntile(5) over (order by coalesce(by_county.primary_care_doctors, 0) / counties.population) as primary_care_quintile
from counties
left join by_county using (fips)
