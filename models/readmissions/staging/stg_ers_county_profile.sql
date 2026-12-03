-- USDA ERS: one row per county with its newest Rural-Urban Continuum Code and the adults' education, 2019-23.
with codes as (
    select
        fips,
        attribute,
        value,
        cast(regexp_extract(attribute, r'(\d{4})') as int64) as year
    from {{ source('raw', 'ers_unemployment') }}
    where starts_with(attribute, 'Rural_Urban_Continuum_Code_') and not ends_with(fips, '000')
),

newest_code as (
    select fips, cast(value as int64) as rural_urban_code, year as rural_urban_code_year
    from codes
    qualify row_number() over (partition by fips order by year desc) = 1
),

education as (
    select
        lpad(fips, 5, '0') as fips,
        max(if(attribute = "Percent of adults with a bachelor's degree or higher, 2019-23", value, null)) as bachelors_or_higher_pct,
        max(if(attribute = 'Percent of adults who are not high school graduates, 2019-23', value, null)) as no_high_school_diploma_pct
    from {{ source('raw', 'ers_education') }}
    where not ends_with(fips, '000')
    group by 1
)

select
    coalesce(newest_code.fips, education.fips) as fips,
    newest_code.rural_urban_code,
    newest_code.rural_urban_code_year,
    education.bachelors_or_higher_pct,
    education.no_high_school_diploma_pct
from newest_code
full outer join education using (fips)
