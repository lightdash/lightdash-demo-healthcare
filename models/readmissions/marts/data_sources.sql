-- One row per raw table: where it comes from, its licence and attribution,
-- and when it was last loaded successfully. Feeds the "About the data" dashboard.
with latest as (
    select *
    from {{ ref('stg_load_log') }}
    where status = 'success'
    qualify row_number() over (partition by source_id, table_name order by loaded_at desc) = 1
),

last_attempt as (
    select *
    from {{ ref('stg_load_log') }}
    where status != 'skipped'
    qualify row_number() over (partition by source_id order by loaded_at desc) = 1
)

select
    registry.source_id,
    registry.source_name,
    registry.publisher,
    registry.url,
    registry.cadence,
    registry.licence,
    registry.attribution,
    registry.table_name,
    registry.stage,
    latest.edition,
    latest.row_count,
    latest.loaded_at as last_loaded_at,
    coalesce(last_attempt.status = 'failed', false) as last_attempt_failed
from {{ ref('source_registry') }} registry
left join latest using (source_id, table_name)
left join last_attempt using (source_id)
