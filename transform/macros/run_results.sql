{#-
  on-run-end: Ergebnis jedes Modells, Seeds und Tests in <product>.meta.dbt_run_results schreiben.
  Das Produkt ergibt sich aus dem Ordner (fqn[1]), auch für Tests aus den yml-Dateien.
-#}
{% macro _sql_str(value) -%}
    {%- if value is none -%}null{%- else -%}'{{ (value | string) | replace("\\", "\\\\") | replace("'", "\\'") }}'{%- endif -%}
{%- endmacro %}


{% macro log_run_results(results) %}
    {%- if execute and results -%}
        {%- for product in var('data_products') -%}
            {%- set rows = [] -%}
            {%- for res in results -%}
                {%- set fqn = res.node.fqn -%}
                {%- if fqn | length > 1 and fqn[1] == product -%}
                    {%- do rows.append(
                        "("
                        ~ _sql_str(invocation_id) ~ ", "
                        ~ "timestamp" ~ _sql_str(run_started_at.strftime('%Y-%m-%d %H:%M:%S')) ~ ", "
                        ~ _sql_str(res.node.unique_id) ~ ", "
                        ~ _sql_str(res.node.resource_type) ~ ", "
                        ~ _sql_str(res.node.name) ~ ", "
                        ~ _sql_str(res.status) ~ ", "
                        ~ (res.failures if res.failures is not none else 'null') ~ ", "
                        ~ (res.execution_time | round(3)) ~ ", "
                        ~ _sql_str(res.message[:1000] if res.message else none) ~ ", "
                        ~ "current_timestamp())"
                    ) -%}
                {%- endif -%}
            {%- endfor -%}
            {%- if rows | length > 0 %}
                {% call statement('create_run_results_' ~ product) -%}
                    create schema if not exists {{ product }}.meta
                {%- endcall %}
                {% call statement('create_run_results_table_' ~ product) -%}
                    create table if not exists {{ product }}.meta.dbt_run_results (
                        invocation_id string comment 'dbt-Aufruf',
                        run_started_at timestamp comment 'Start des dbt-Aufrufs (UTC)',
                        unique_id string comment 'dbt-Knoten, z. B. model.kpdw.stg_slf__stations',
                        resource_type string comment 'model, seed oder test',
                        name string,
                        status string comment 'success, error, pass, warn, fail, skipped',
                        failures bigint comment 'Anzahl fehlerhafter Zeilen (Tests)',
                        execution_time_s double,
                        message string,
                        logged_at timestamp
                    ) comment 'Laufprotokoll und Testresultate von dbt (on-run-end)'
                {%- endcall %}
                {% call statement('insert_run_results_' ~ product) -%}
                    insert into {{ product }}.meta.dbt_run_results values
                    {{ rows | join(',\n') }}
                {%- endcall %}
            {%- endif -%}
        {%- endfor -%}
    {%- endif -%}
{% endmacro %}
