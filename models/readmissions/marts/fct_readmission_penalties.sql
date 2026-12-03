-- One row per hospital and federal fiscal year: the cut to its Medicare payments for excess readmissions.
with years as (
    select * from {{ ref('stg_hrrp_hospital_years') }}
),

hospitals as (
    select
        *,
        count(*) over (partition by facility_name, city, state) as same_name_and_place
    from {{ ref('stg_hospitals') }}
),

-- A hospital that has closed or merged is no longer on Care Compare, so it has no state there. The first two
-- characters of a hospital number are a state code, read here from the hospitals that are still listed.
state_codes as (
    select substr(facility_id, 1, 2) as state_code, state
    from hospitals
    group by state_code, state
    qualify row_number() over (partition by state_code order by count(*) desc) = 1
),

conditions as (
    select fiscal_year, facility_id, countif(is_penalised) as conditions_penalised
    from {{ ref('stg_hrrp_condition_years') }}
    group by fiscal_year, facility_id
),

joined as (
    select
        years.fiscal_year,
        years.facility_id,
        coalesce(
            concat(
                hospitals.facility_name, ' (', initcap(hospitals.city), ', ', hospitals.state, ')',
                if(hospitals.same_name_and_place > 1, concat(' #', hospitals.facility_id), '')
            ),
            concat('Hospital ', years.facility_id, ' (no longer listed)')
        ) as hospital,
        coalesce(hospitals.state, state_codes.state) as state,
        {{ ownership_group('hospitals.hospital_ownership') }} as ownership_group,
        hospitals.overall_rating,
        hospitals.facility_id is not null as is_listed,
        counties.county_fips,
        counties.county_fips_2022,
        years.payment_adjustment_factor,
        round((1 - years.payment_adjustment_factor) * 100, 2) as penalty_pct,
        years.dual_proportion * 100 as low_income_patient_pct,
        years.peer_group,
        coalesce(conditions.conditions_penalised, 0) as conditions_penalised
    from years
    left join hospitals using (facility_id)
    left join state_codes on state_codes.state_code = substr(years.facility_id, 1, 2)
    left join conditions using (fiscal_year, facility_id)
    left join {{ ref('stg_hospital_counties') }} as counties using (facility_id)
)

select
    concat(joined.facility_id, '-', cast(joined.fiscal_year as string)) as hospital_year_id,
    joined.*,
    date(fiscal_year, 1, 1) as fiscal_year_date,
    concat('FY ', cast(fiscal_year as string)) as fiscal_year_label,
    penalty_pct > 0 as is_penalised,
    if(penalty_pct > 0, 'Penalised', 'Not penalised') as penalty_label,
    case
        when penalty_pct = 0 then '1. No penalty'
        when penalty_pct < 0.25 then '2. Under 0.25%'
        when penalty_pct < 0.5 then '3. 0.25% to 0.5%'
        when penalty_pct < 1 then '4. 0.5% to 1%'
        else '5. 1% to 3%'
    end as penalty_band,
    case peer_group
        when 1 then '1 (fewest)'
        when 5 then '5 (most)'
        else cast(peer_group as string)
    end as peer_group_label,
    fiscal_year = max(fiscal_year) over () as is_latest_year,
    penalty_pct - lag(penalty_pct) over (partition by facility_id order by fiscal_year) as penalty_change,
    avg(penalty_pct) over (partition by fiscal_year) as national_average_penalty_pct,
    avg(penalty_pct) over (partition by fiscal_year, state) as state_average_penalty_pct,
    avg(penalty_pct) over (partition by fiscal_year, peer_group) as peer_group_average_penalty_pct
from joined
