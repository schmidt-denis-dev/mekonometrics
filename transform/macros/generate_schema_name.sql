{% macro generate_schema_name(custom_schema_name, node) -%}
    {# Write directly to `staging`, `intermediate`, `marts` instead of `staging_marts`. #}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
