{#-
  Excel-Dateien (XLSX) aus dem Landing lesen, robust gegen unbekannte Spalten und Titelzeilen.

  - Liest nur die jüngste load_date-Partition (jede Ladung enthält alle Dateien) und jede Datei einzeln
    (UNION ALL), damit read_files keine Schemas verschiedener Dateien zusammenführen muss.
  - header_rows=1 (Standard): erste Zeile = Spaltennamen, Spark erkennt die Typen pro Spalte (Datum als
    Zeitstempel -> ISO-Text). Für Dateien mit fester Kopfzeile in Zeile 1 (ANENA, geprüft Dez 2026).
  - header_rows=0: alle Zeilen kommen als Daten (_c0, _c1, …). Die Kopfzeile wird pro Datei über header_regex
    erkannt (bei mehreren Treffern die Zeile mit den meisten gefüllten Zellen), wie bei csv_records. Für Dateien
    mit Titelzeilen über der Kopfzeile.
  - Spaltennamen: klein, Akzente entfernt (é -> e), Sonderzeichen -> «_». «Date de l'accident» -> date_de_l_accident.
  - Ergebnis: _source_file, _load_date, r (map<string,string>). Zeilen vor der Kopfzeile bleiben als Daten drin und
    fallen im Modell über einen leeren Pflichtwert weg.
  - Var excel_data_address: optional Blatt/Bereich (z. B. 'Feuil1'), Standard = erstes Blatt.

  Excel-Support in read_files ist bei Databricks Beta (format => 'excel').
-#}
{% macro excel_records(source_name, table_name, dataset, header_regex, max_cols=120, suffix='.xlsx', data_address=none, header_rows=1) -%}
    {%- set directory = latest_partition(source_name, table_name, dataset, always_list=true) -%}
    {%- if not execute -%}
    select cast(null as string) as _source_file, cast(null as date) as _load_date, cast(null as map<string, string>) as r
    where false
    {%- else -%}
    {%- set load_date = modules.re.search('load_date=([0-9]{4}-[0-9]{2}-[0-9]{2})', directory).group(1) -%}
    {%- set files = list_file_names(directory, suffix) -%}
    {%- if files | length == 0 -%}
        {{ exceptions.raise_compiler_error('Keine ' ~ suffix ~ '-Datei in ' ~ directory) }}
    {%- endif -%}
    with _raw as (
        {%- for f in files %}
        select
            '{{ directory }}/{{ f | replace("'", "\\'") }}' as _source_file,
            date'{{ load_date }}' as _load_date,
            from_json(to_json(struct(*)), 'map<string,string>') as _m
        from read_files(
            '{{ directory }}/{{ f | replace("'", "\\'") }}',
            format => 'excel',
            headerRows => {{ header_rows }},
            {%- if data_address %}
            dataAddress => '{{ data_address }}',
            {%- endif %}
            schemaEvolutionMode => 'none'
        )
        {% if not loop.last %}union all{% endif %}
        {%- endfor %}
    ),
    {%- if header_rows | int == 1 %}
    _named as (
        select
            _source_file,
            _load_date,
            map_filter(
                transform_keys(_m, (k, v) -> {{ normalize_column_name('k') }}),
                (k, v) -> k <> '' and nullif(trim(v), '') is not null
            ) as r
        from _raw
    )
    select * from _named where size(r) > 0
    {%- else %}
    {{ _excel_rows_to_records(header_regex, max_cols) }}
    {%- endif %}
    {%- endif -%}
{%- endmacro %}


{#- Teil 2 (ohne Dateizugriff, darum auch lokal mit Spark testbar): _raw(_source_file, _load_date, _m) -> r. -#}
{% macro _excel_rows_to_records(header_regex, max_cols=120) -%}
    _arrays as (
        select
            _source_file,
            _load_date,
            transform(
                sequence(0, {{ max_cols }}),
                i -> nullif(trim(coalesce(try_element_at(_m, concat('_c', i)), try_element_at(_m, concat('_C', i)))), '')
            ) as _values
        from _raw
    ),
    _flagged as (
        select
            *,
            size(filter(_values, v -> v is not null)) as _filled,
            exists(_values, v -> v rlike '{{ header_regex }}') as _header_candidate
        from _arrays
    ),
    _headers as (
        select
            _source_file,
            max_by(
                transform(_values, h -> {{ normalize_column_name('h') }}),
                _filled
            ) as _header,
            max_by(_values, _filled) as _header_raw
        from _flagged
        where _header_candidate
        group by _source_file
    )
    select
        a._source_file,
        a._load_date,
        map_from_entries(
            filter(
                transform(h._header, (k, i) -> named_struct('key', k, 'value', a._values[i])),
                e -> e.key is not null and e.key <> ''
            )
        ) as r
    from _flagged as a
    inner join _headers as h on a._source_file = h._source_file
    where a._values != h._header_raw
{%- endmacro %}


{#- Spaltenname normalisieren: klein, ohne Akzente, Sonderzeichen -> «_». -#}
{% macro normalize_column_name(expr) -%}
    lower(regexp_replace(regexp_replace(
        translate(trim({{ expr }}), 'éèêëàâäîïôöùûüçÉÈÊËÀÂÄÎÏÔÖÙÛÜÇœŒ°', 'eeeeaaaiioouuucEEEEAAAIIOOUUUCoO '),
        '[^A-Za-z0-9]+', '_'), '^_+|_+$', ''))
{%- endmacro %}




{#- Datum aus Excel: ISO-Text, Zeitstempel-Text, dd/MM/yyyy, dd.MM.yyyy oder Excel-Seriennummer (Tage seit 1899-12-30). -#}
{% macro excel_date(expr) -%}
    coalesce(
        try_to_date(substr({{ expr }}, 1, 10), 'yyyy-MM-dd'),
        try_to_date({{ expr }}, 'd/M/yyyy'),
        try_to_date(substr({{ expr }}, 1, 10), 'd/M/yyyy'),
        try_to_date({{ expr }}, 'd.M.yyyy'),
        try_to_date({{ expr }}, 'd/M/yy'),
        case
            when {{ expr }} rlike '^[0-9]{4,5}([.][0-9]+)?$' and try_cast({{ expr }} as double) between 20000 and 80000
            then date_add(date'1899-12-30', cast(floor(try_cast({{ expr }} as double)) as int))
        end
    )
{%- endmacro %}


{#- Grad/Minuten/Sekunden-Text («45°15'14.40''N 6°1'58.40''E», auch mit ’ und Dezimalkomma) -> Dezimalgrad.
    axis 'lat' nimmt den Teil mit N/S, 'lon' den mit E/O/W (O = Ouest). Apostrophe werden vorher zu «|». -#}
{% macro dms_to_decimal(expr, axis) -%}
    {%- set hemi = 'NS' if axis == 'lat' else 'EOW' -%}
    {%- set norm = "translate(" ~ expr ~ ", concat(chr(39), '’″′,º'), '||||.°')" -%}
    {%- set rx = "'([0-9]+) *° *([0-9]+) *[|] *([0-9]+[.]?[0-9]*) *[|]* *([" ~ hemi ~ "])'" -%}
    case when regexp_extract({{ norm }}, {{ rx }}, 4) <> '' then
        (
            try_cast(regexp_extract({{ norm }}, {{ rx }}, 1) as double)
            + try_cast(regexp_extract({{ norm }}, {{ rx }}, 2) as double) / 60
            + try_cast(regexp_extract({{ norm }}, {{ rx }}, 3) as double) / 3600
        ) * case when regexp_extract({{ norm }}, {{ rx }}, 4) in ('S', 'O', 'W') then -1 else 1 end
    end
{%- endmacro %}
