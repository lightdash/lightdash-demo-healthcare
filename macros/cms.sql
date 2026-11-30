{# CMS writes "Not Available", "N/A", "Too Few to Report" and similar into number columns. Anything that is not a number becomes null. #}
{% macro cms_number(column) %}safe_cast(nullif(trim({{ column }}), '') as float64){% endmacro %}

{# Dates arrive as MM/DD/YYYY. #}
{% macro cms_date(column) %}safe.parse_date('%m/%d/%Y', {{ column }}){% endmacro %}

{# CMS lists twelve kinds of owner. Three groups are enough to compare. #}
{% macro ownership_group(column) %}
case
    when {{ column }} like 'Voluntary non-profit%' then 'Non-profit'
    when {{ column }} in ('Proprietary', 'Physician') then 'For-profit'
    when {{ column }} is null then 'Not listed'
    else 'Government'
end
{% endmacro %}
