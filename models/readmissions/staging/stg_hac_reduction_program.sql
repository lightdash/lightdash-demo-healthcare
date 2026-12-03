select
    facility_id,
    safe_cast(fiscal_year as int64) as fiscal_year,
    {{ cms_number('psi_90_composite_value') }} as psi_90,
    {{ cms_number('clabsi_sir') }} as clabsi_sir,
    {{ cms_number('cauti_sir') }} as cauti_sir,
    {{ cms_number('ssi_sir') }} as ssi_sir,
    {{ cms_number('cdi_sir') }} as cdi_sir,
    {{ cms_number('mrsa_sir') }} as mrsa_sir,
    {{ cms_number('total_hac_score') }} as total_hac_score,
    -- "N/A" is a hospital CMS could not score; it is neither cut nor spared.
    case payment_reduction when 'Yes' then true when 'No' then false end as is_penalised
from {{ source('raw', 'hac_reduction_program') }}
