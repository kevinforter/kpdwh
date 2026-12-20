{#-
  Lesen aus dem Landing-Volume im raw-Catalog (Dagster schreibt dort unverändert):
    /Volumes/<raw_catalog>/<raw_quelle>/landing/<datensatz>/load_date=YYYY-MM-DD/<datei>

  Alle Leser liefern _source_file, _load_date und je nach Format value (Text) oder r (map<string,string>,
  Schlüssel klein geschrieben, Sonderzeichen -> «_»). Spalten werden über den Namen aus r geholt
  (try_element_at: fehlende Spalte = NULL statt Fehler). So stören unterschiedliche Spaltensätze pro Datei
  (z. B. MeteoSchweiz-Stationen mit/ohne Sensoren) nicht.

  Hinweis: Spark ignoriert Dateien mit «_» am Anfang, also auch _manifest.json (gewollt).
-#}

{#- Pfad (mit Glob) im Landing. Registriert die dbt-Source = Dagster-raw-Asset als Abhängigkeit (Lineage). -#}
{% macro landing_path(source_name, table_name, dataset, file_glob='*') -%}
    {%- set _src = source(source_name, table_name) -%}
    /Volumes/{{ var('raw_catalog') }}/{{ source_name }}/landing/{{ dataset }}/load_date=*/{{ file_glob }}
{%- endmacro %}


{% macro _landing_meta_columns() -%}
    _metadata.file_path as _source_file,
    to_date(regexp_extract(_metadata.file_path, 'load_date=([0-9]{4}-[0-9]{2}-[0-9]{2})', 1)) as _load_date
{%- endmacro %}


{#- Inkrementell nur die jüngsten Partitionen lesen (ab letzter geladener - landing_lookback_days). -#}
{% macro landing_incremental_filter(column='_load_date') -%}
    {%- if is_incremental() -%}
    where {{ column }} >= (
        select coalesce(date_sub(max(_load_date), {{ var('landing_lookback_days') }}), date'1900-01-01') from {{ this }}
    )
    {%- endif -%}
{%- endmacro %}


{#- Textdateien zeilenweise (oder ganze Datei mit whole_text). -#}
{% macro landing_text(path, whole_text=false) -%}
    select * from (
        select
            {{ _landing_meta_columns() }},
            value
        from read_files('{{ path }}', format => 'text'{% if whole_text %}, wholeText => true{% endif %})
    )
    {{ landing_incremental_filter() }}
{%- endmacro %}


{#-
  CSV robust lesen: Zeilen als Text, Kopfzeile pro Datei über header_regex erkennen, jede Datenzeile mit
  from_csv parsen und über die Kopfzeile derselben Datei in eine map Spaltenname -> Wert umwandeln.
  Leere Felder werden NULL. Zeilen vor der Kopfzeile (z. B. «Update …» bei EnviDat) bleiben als Datenzeilen
  drin und fallen im Modell über einen leeren Schlüssel weg.
  unwrap_quoted_lines: Zeilen, die als Ganzes in "…" stehen (EnviDat-Unfälle), vorher auspacken.
-#}
{% macro csv_records(path, header_regex, sep=',', max_cols=80, unwrap_quoted_lines=false) -%}
    {%- set cols = range(max_cols) -%}
    with _raw as (
        {{ landing_text(path) }}
    ),
    _lines as (
        select
            _source_file,
            _load_date,
            {%- if unwrap_quoted_lines %}
            case when line like '"%"' then replace(substr(line, 2, length(line) - 2), '""', '"') else line end as line
            {%- else %}
            line
            {%- endif %}
        from (
            select _source_file, _load_date, trim(TRAILING '\r' FROM replace(value, '﻿', '')) as line
            from _raw
        )
        where trim(line) <> ''
    ),
    _cells as (
        select
            _source_file,
            _load_date,
            line rlike '{{ header_regex }}' as _is_header,
            from_csv(
                line,
                '{% for i in cols %}c{{ i }} STRING{% if not loop.last %}, {% endif %}{% endfor %}',
                map('sep', '{{ sep }}')
            ) as _p
        from _lines
    ),
    _arrays as (
        select
            _source_file,
            _load_date,
            _is_header,
            array({% for i in cols %}_p.c{{ i }}{% if not loop.last %}, {% endif %}{% endfor %}) as _values
        from _cells
    ),
    _headers as (
        select
            _source_file,
            any_value(
                transform(_values, h -> lower(regexp_replace(regexp_replace(trim(h), '[^A-Za-z0-9]+', '_'), '^_+|_+$', '')))
            ) as _header
        from _arrays
        where _is_header
        group by _source_file
    )
    select
        a._source_file,
        a._load_date,
        map_from_entries(
            filter(
                transform(h._header, (k, i) -> named_struct('key', k, 'value', nullif(trim(a._values[i]), ''))),
                e -> e.key is not null and e.key <> ''
            )
        ) as r
    from _arrays as a
    inner join _headers as h on a._source_file = h._source_file
    where not a._is_header
{%- endmacro %}


{#- CSV mit dem eingebauten Leser (für Dateien mit fester Struktur und besonderem Encoding, z. B. Windows-1252). -#}
{% macro csv_records_native(path, sep=',', encoding='UTF-8') -%}
    select * from (
        select
            {{ _landing_meta_columns() }},
            transform_keys(
                from_json(to_json(struct(*)), 'map<string,string>'),
                (k, v) -> lower(regexp_replace(regexp_replace(trim(k), '[^A-Za-z0-9]+', '_'), '^_+|_+$', ''))
            ) as r
        from read_files(
            '{{ path }}',
            format => 'csv',
            header => true,
            sep => '{{ sep }}',
            encoding => '{{ encoding }}',
            inferColumnTypes => false
        )
    )
    {{ landing_incremental_filter() }}
{%- endmacro %}


{#- JSON-Datei mit einem Array flacher Objekte (SLF Live-API): ein Objekt = ein Datensatz r. -#}
{% macro json_records(path) -%}
    select
        _source_file,
        _load_date,
        transform_keys(_r, (k, v) -> lower(k)) as r
    from (
        select
            _source_file,
            _load_date,
            explode(coalesce(from_json(value, 'array<map<string,string>>'), array(from_json(value, 'map<string,string>')))) as _r
        from ({{ landing_text(path, whole_text=true) }})
    )
    where _r is not null
{%- endmacro %}


{#- Spalte aus r holen (NULL, wenn es sie in der Datei nicht gibt); mehrere Namen = erster vorhandener. -#}
{% macro rv(names) -%}
    {%- if names is string -%}
        try_element_at(r, '{{ names }}')
    {%- else -%}
        coalesce({% for n in names %}try_element_at(r, '{{ n }}'){% if not loop.last %}, {% endif %}{% endfor %})
    {%- endif -%}
{%- endmacro %}


{#- Ladeprotokoll aus der Dateiliste des Landings (ohne Inhalt zu lesen). -#}
{% macro landing_file_log(source_name, tables) -%}
    {%- for t in tables %}{% set _src = source(source_name, t) %}{% endfor -%}
    select
        sha2(path, 256) as _key,
        regexp_extract(path, '/landing/([^/]+)/load_date=', 1) as dataset,
        to_date(regexp_extract(path, 'load_date=([0-9]{4}-[0-9]{2}-[0-9]{2})', 1)) as load_date,
        regexp_extract(path, '([^/]+)$', 1) as file_name,
        path,
        length as bytes,
        modificationTime as modified_at,
        current_timestamp() as _loaded_at
    from read_files('/Volumes/{{ var("raw_catalog") }}/{{ source_name }}/landing/*/load_date=*/*', format => 'binaryFile')
    {%- if is_incremental() %}
    where modificationTime >= (select coalesce(max(modified_at), timestamp'1900-01-01') from {{ this }})
    {%- endif %}
{%- endmacro %}


{#-
  Jüngste load_date-Partition eines Datensatzes als Pfad (LIST auf den Ordner, kein Dateiinhalt).
  Für Datensätze, bei denen jede Ladung den ganzen Stand enthält (MeteoSchweiz recent/historical, Metadaten):
  ältere Partitionen sind darin enthalten und müssen nicht gelesen werden.
  Var use_latest_partition: false -> wieder alle Partitionen (Glob), falls LIST Probleme macht.
  always_list=true: immer einen konkreten Ordner liefern (für Leser, die Dateien einzeln ansprechen, z. B. Excel).
-#}
{% macro latest_partition(source_name, table_name, dataset, always_list=false) -%}
    {%- set _src = source(source_name, table_name) -%}
    {%- set base = '/Volumes/' ~ var('raw_catalog') ~ '/' ~ source_name ~ '/landing/' ~ dataset -%}
    {%- if not execute or (not var('use_latest_partition') and not always_list) -%}
        {{ return(base ~ '/load_date=*') }}
    {%- endif -%}
    {%- set res = run_query("LIST '" ~ base ~ "'") -%}
    {%- set dates = [] -%}
    {%- for row in res.rows -%}
        {%- set m = modules.re.search('load_date=([0-9]{4}-[0-9]{2}-[0-9]{2})', (row[0] ~ ' ' ~ row[1])) -%}
        {%- if m %}{% do dates.append(m.group(1)) %}{% endif -%}
    {%- endfor -%}
    {%- if dates | length == 0 -%}
        {{ exceptions.raise_compiler_error('Keine load_date-Partition in ' ~ base) }}
    {%- endif -%}
    {{ return(base ~ '/load_date=' ~ (dates | max)) }}
{%- endmacro %}


{#- Dateinamen in einem Ordner (LIST), sortiert. -#}
{% macro list_file_names(directory, suffix='.csv') -%}
    {%- set res = run_query("LIST '" ~ directory ~ "'") -%}
    {%- set names = [] -%}
    {%- for row in res.rows -%}
        {%- set name = (row[1] | string).rstrip('/') -%}
        {%- if name.endswith(suffix) and not name.startswith('_') %}{% do names.append(name) %}{% endif -%}
    {%- endfor -%}
    {{ return(names | sort) }}
{%- endmacro %}
