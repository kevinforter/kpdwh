{#- Schema genau so wie konfiguriert (stg, ods, mart, meta), ohne Präfix des Target-Schemas. -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}{{ target.schema }}{%- else -%}{{ custom_schema_name | trim }}{%- endif -%}
{%- endmacro %}


{#- Tabellenname = Teil nach «__»: stg_meteoschweiz__stations -> meteoschweiz.stg.stations,
    mart_slf__dim_station -> slf.mart.dim_station. Modellnamen bleiben im Projekt eindeutig. -#}
{% macro generate_alias_name(custom_alias_name=none, node=none) -%}
    {%- if custom_alias_name -%}
        {{ custom_alias_name | trim }}
    {%- elif node.resource_type in ['model', 'seed', 'snapshot'] and '__' in node.name -%}
        {{ node.name.split('__', 1)[1] }}
    {%- else -%}
        {{ node.name }}
    {%- endif -%}
{%- endmacro %}
