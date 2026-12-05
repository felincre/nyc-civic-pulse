{% macro diff_hours(start_ts, end_ts) -%}
    {%- if target.type == 'redshift' -%}
        datediff(second, cast({{ start_ts }} as timestamp), cast({{ end_ts }} as timestamp)) / 3600.0
    {%- else -%}
        extract(epoch from ({{ end_ts }} - {{ start_ts }})) / 3600.0
    {%- endif -%}
{%- endmacro %}
