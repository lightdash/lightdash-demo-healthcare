-- One row per hospital on Care Compare, with where it stands in the newest year of the readmissions programme.
with hospitals as (
    select
        *,
        count(*) over (partition by facility_name, city, state) as same_name_and_place
    from {{ ref('stg_hospitals') }}
),

penalties as (
    select
        facility_id,
        max(if(is_latest_year, penalty_pct, null)) as latest_penalty_pct,
        logical_or(is_latest_year) as in_readmissions_programme,
        logical_or(is_latest_year and is_penalised) as is_penalised,
        max(if(is_latest_year, peer_group, null)) as peer_group,
        countif(is_penalised) as years_penalised,
        count(*) as years_in_programme
    from {{ ref('fct_readmission_penalties') }}
    group by facility_id
)

select
    hospitals.facility_id,
    -- CMS publishes names in capitals. The town and state are added because many names are shared by two or more hospitals.
    concat(
        hospitals.facility_name, ' (', initcap(hospitals.city), ', ', hospitals.state, ')',
        if(hospitals.same_name_and_place > 1, concat(' #', hospitals.facility_id), '')
    ) as hospital,
    hospitals.facility_name,
    initcap(hospitals.city) as city,
    hospitals.state,
    initcap(hospitals.county) as county,
    counties.county_fips,
    counties.county_fips_2022,
    counties.county_match_method,
    hospitals.zip_code,
    hospitals.hospital_type,
    hospitals.hospital_ownership,
    {{ ownership_group('hospitals.hospital_ownership') }} as ownership_group,
    hospitals.has_emergency_services,
    hospitals.overall_rating,
    coalesce(penalties.in_readmissions_programme, false) as in_readmissions_programme,
    coalesce(penalties.is_penalised, false) as is_penalised,
    penalties.latest_penalty_pct,
    penalties.peer_group,
    coalesce(penalties.years_penalised, 0) as years_penalised,
    coalesce(penalties.years_in_programme, 0) as years_in_programme
from hospitals
left join penalties using (facility_id)
left join {{ ref('stg_hospital_counties') }} as counties using (facility_id)
