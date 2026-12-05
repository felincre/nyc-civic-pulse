{% macro diff_hours(start_ts, end_ts) -%}
    {%- if target.type == 'redshift' -%}
        datediff(second, {{ start_ts }}, {{ end_ts }}) / 3600.0
    {%- else -%}
        extract(epoch from ({{ end_ts }} - {{ start_ts }})) / 3600.0
    {%- endif -%}
{%- endmacro %}
