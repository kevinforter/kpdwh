{#-
  MeteoSchweiz-Tageswerte: schlankes Parsing ohne from_csv/map. Die Messdateien haben keine Anführungszeichen,
  darum reicht split(';'). Spalte 1 = station_abbr, Spalte 2 = reference_timestamp, ab Spalte 3 Parameter.
  Ausgabe im Langformat (eine Zeile pro Station, Tag, Parameter).
-#}
{% macro meteoschweiz_daily_long(network, path) -%}
    with _lines as (
        select
            _metadata.file_path as _source_file,
            to_date(regexp_extract(_metadata.file_path, 'load_date=([0-9]{4}-[0-9]{2}-[0-9]{2})', 1)) as _load_date,
            split(trim(TRAILING '\r' FROM replace(value, '﻿', '')), ';') as cells
        from read_files('{{ path }}', format => 'text')
        where trim(value) <> ''
    ),
    _headers as (
        select _source_file, any_value(transform(cells, h -> lower(trim(h)))) as header
        from _lines
        where try_element_at(cells, 1) = 'station_abbr'
        group by _source_file
    )
    select /*+ BROADCAST(h) */
        '{{ network }}' as network,
        upper(try_element_at(l.cells, 1)) as station_abbr,
        to_date(try_to_timestamp(try_element_at(l.cells, 2), 'dd.MM.yyyy HH:mm')) as measure_date,
        try_element_at(h.header, v.pos + 1) as parameter,
        try_cast(v.raw_value as double) as value,
        regexp_extract(l._source_file, '/landing/([^/]+)/load_date=', 1) as dataset,
        l._source_file,
        l._load_date
    from _lines as l
    inner join _headers as h on l._source_file = h._source_file
    lateral view posexplode(l.cells) v as pos, raw_value
    where try_element_at(l.cells, 1) <> 'station_abbr'
      and v.pos >= 2
      and trim(v.raw_value) <> ''
{%- endmacro %}


{#- Vollständiges Select für stg.measurements_daily aus [(network, pfad), …], dedupliziert. -#}
{% macro meteoschweiz_daily_select(parts) -%}
    with long as (
        {%- for network, path in parts %}
        select * from ({{ meteoschweiz_daily_long(network, path) }})
        {%- if not loop.last %}
        union all
        {%- endif %}
        {%- endfor %}
    )
    select
        {{ surrogate_key(['network', 'station_abbr', 'measure_date', 'parameter']) }} as _key,
        network,
        station_abbr,
        measure_date,
        parameter,
        value,
        dataset,
        _source_file,
        _load_date,
        current_timestamp() as _loaded_at
    from long
    where station_abbr is not null and measure_date is not null and parameter is not null and value is not null
    qualify row_number() over (
        partition by network, station_abbr, measure_date, parameter
        order by _load_date desc, case when dataset like '%historical' then 0 else 1 end, _source_file desc
    ) = 1
{%- endmacro %}


{#-
  Historie (…_d_historical) in Batches in stg.measurements_daily mergen, danach jeweils mart.fct_weather_daily
  nachführen. Liest nur die jüngste historical-Partition. stg wird nicht neu aufgebaut, nur ergänzt.

    dbt run-operation backfill_meteoschweiz_historical --profiles-dir .
    dbt run-operation backfill_meteoschweiz_historical --profiles-dir . --args '{batch_size: 10, networks: [smn_precip]}'

  Voraussetzung: ein normaler `dbt build` für meteoschweiz ist einmal gelaufen (Tabellen existieren).
-#}
{% macro backfill_meteoschweiz_historical(batch_size=15, networks=['smn', 'smn_precip'], update_mart=true) %}
    {%- set stg = ref('stg_meteoschweiz__measurements_daily') -%}
    {%- set mart = ref('mart_meteoschweiz__fct_weather_daily') -%}
    {%- if adapter.get_relation(stg.database, stg.schema, stg.identifier) is none -%}
        {{ exceptions.raise_compiler_error('Zuerst dbt build für meteoschweiz laufen lassen: ' ~ stg ~ ' fehlt.') }}
    {%- endif -%}
    {%- set mart_exists = update_mart and adapter.get_relation(mart.database, mart.schema, mart.identifier) is not none -%}
    {%- set config = {
        'smn': ('smn_data_landing', 'smn_d_historical'),
        'smn_precip': ('smn_precip_data_landing', 'smn_precip_d_historical'),
    } -%}
    {%- for network in networks -%}
        {%- set table_name, dataset = config[network] -%}
        {%- set partition = latest_partition('raw_meteoschweiz', table_name, dataset) -%}
        {%- set files = list_file_names(partition) -%}
        {%- set n_batches = ((files | length) / batch_size) | round(0, 'ceil') | int -%}
        {{ log(network ~ ': ' ~ (files | length) ~ ' Dateien in ' ~ partition ~ ', ' ~ n_batches ~ ' Batches', info=true) }}
        {%- for i in range(n_batches) -%}
            {%- set batch = files[i * batch_size:(i + 1) * batch_size] -%}
            {%- set path = partition ~ '/' ~ ('{' ~ (batch | join(',')) ~ '}' if batch | length > 1 else batch[0]) -%}
            {% call statement('merge_stg_' ~ network ~ '_' ~ i) -%}
                merge into {{ stg }} as t
                using ({{ meteoschweiz_daily_select([(network, path)]) }}) as s
                on t._key = s._key
                when matched then update set *
                when not matched then insert *
            {%- endcall %}
            {%- if mart_exists %}
                {% call statement('merge_mart_' ~ network ~ '_' ~ i) -%}
                    merge into {{ mart }} as t
                    using ({{ meteoschweiz_weather_daily_select(mart) }}) as s
                    on t._key = s._key
                    when matched then update set *
                    when not matched then insert *
                {%- endcall %}
            {%- endif %}
            {{ log(network ~ ': Batch ' ~ (i + 1) ~ '/' ~ n_batches ~ ' fertig (' ~ (batch | length) ~ ' Stationen)', info=true) }}
        {%- endfor -%}
    {%- endfor -%}
{% endmacro %}


{#- Select für mart.fct_weather_daily. changed_since: Relation der Mart-Tabelle (inkrementell) oder none (alles). -#}
{% macro meteoschweiz_weather_daily_select(changed_since=none) -%}
    {%- set params = [
        ('tre200d0', 'temp_mean_c'),
        ('tre200dn', 'temp_min_c'),
        ('tre200dx', 'temp_max_c'),
        ('ure200d0', 'rel_humidity_pct'),
        ('prestad0', 'pressure_station_hpa'),
        ('rre150d0', 'precip_mm'),
        ('htoautd0', 'snow_depth_auto_cm'),
        ('hto000d0', 'snow_depth_manual_cm'),
        ('hns000d0', 'fresh_snow_cm'),
        ('sre000d0', 'sunshine_min'),
        ('gre000d0', 'global_radiation_wm2'),
        ('fu3010d0', 'wind_mean_kmh'),
        ('fu3010d1', 'gust_max_kmh'),
        ('dkl010d0', 'wind_direction_deg'),
    ] -%}
    {%- set ods = ref('ods_meteoschweiz__measurement_daily') -%}
    with
    {%- if changed_since is not none %}
    changed as (
        select distinct station_key, measure_date
        from {{ ods }}
        where _loaded_at > (select coalesce(max(_loaded_at), timestamp'1900-01-01') from {{ changed_since }})
    ),
    {%- endif %}
    measurements as (
        select m.*
        from {{ ods }} as m
        {%- if changed_since is not none %}
        inner join changed as c on m.station_key = c.station_key and m.measure_date = c.measure_date
        {%- endif %}
    )
    select
        {{ surrogate_key(['station_key', 'measure_date']) }} as _key,
        station_key,
        measure_date,
        {%- for code, name in params %}
        max(case when parameter = '{{ code }}' then value end) as {{ name }},
        {%- endfor %}
        count(*) as n_parameters,
        max(_loaded_at) as _loaded_at
    from measurements
    group by station_key, measure_date
{%- endmacro %}
