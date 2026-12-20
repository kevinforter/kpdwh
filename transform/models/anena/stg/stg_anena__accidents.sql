-- Lawinenunfälle Frankreich (ANENA): XLSX-Exporte der Unfalldatenbank Sphinx (5 Dateien, 1980/81–2022/23,
-- 18 Spalten) und die Tabelle der letzten Saison (2024/25, 37 Spalten, mit Massiv, Koordinaten, Lawinengrösse).
-- Geprüft an den echten Dateien (Dez 2026): ein Blatt pro Datei, Kopfzeile in Zeile 1, Datum als Excel-Datum.
-- Jede Ladung enthält alle Dateien; gelesen wird die jüngste load_date-Partition, jede XLSX einzeln
-- (Makro excel_records). Spaltennamen normalisiert: klein, ohne Akzente, «_» (nb décédés -> nb_decedes).
-- Spalten, die nur eine Datei hat, sind in den anderen NULL; die ganze Zeile steht in record.
--
-- Schlüssel: code_accident (z. B. 2425-38-01 = Saison 24/25, Département 38, laufende Nummer), Unfalldatum
-- (der Code ist nicht ganz eindeutig: 0607-38-07 steht für zwei Unfälle) und Zeitraum der Datei (file_family aus
-- dem Dateinamen, z. B. 1980-1990, 2024-2025). Fehlt der Code, Hash über die Zeile.
-- Die jüngste Ladung gewinnt (ANENA ersetzt die Dateien bei Korrekturen, der Dateiname ändert sich dabei).

with records as (
    {{ excel_records(
        'raw_anena', 'accidents_landing', 'accidents',
        '(?i)^ *date',
        data_address=var('anena_excel_data_address'),
        header_rows=var('anena_excel_header_rows')
    ) }}
),

extracted as (
    select
        regexp_extract(_source_file, '([^/]+)$', 1) as file_name,
        coalesce(
            nullif(regexp_extract(regexp_extract(_source_file, '([^/]+)$', 1), '((?:19|20)[0-9]{2}-(?:19|20)[0-9]{2})', 1), ''),
            regexp_extract(_source_file, '([^/]+)$', 1)
        ) as file_family,
        {{ rv(['code_accident', 'code']) }} as accident_code,
        {{ rv('saison') }} as season_raw,
        {{ rv(['date', 'date_accident', 'date_de_l_accident']) }} as date_raw,
        {{ rv(['departement', 'dept', 'dep']) }} as departement_raw,
        {{ rv('commune') }} as commune,
        {{ rv('massif') }} as massif,
        {{ rv(['site', 'lieu', 'lieu_dit']) }} as site,
        {{ rv(['coordonnees_zd', 'coordonnees']) }} as coordinates_raw,
        {{ rv('altitude') }} as altitude_raw,
        {{ rv(['inclinaison', 'pente']) }} as inclination_class,
        {{ rv(['orientation', 'exposition']) }} as aspect,
        {{ rv('groupe') }} as group_raw,
        {{ rv(['nb_emportes', 'emportes']) }} as caught_raw,
        {{ rv(['nb_ensevelis_tete', 'ensevelis_totalement']) }} as fully_buried_raw,
        {{ rv('ensevelis_partiels_critiques') }} as partly_buried_critical_raw,
        {{ rv(['nb_decedes', 'decedes', 'nb_morts', 'morts']) }} as dead_raw,
        {{ rv(['nb_blesses', 'blesses']) }} as injured_raw,
        {{ rv(['nb_indemnes', 'indemnes']) }} as uninjured_raw,
        {{ rv(['activite_recreative', 'activite']) }} as activity,
        {{ rv('non_recreative') }} as activity_non_recreational,
        {{ rv('materiel_de_progression') }} as equipment,
        {{ rv('evolution') }} as movement,
        {{ rv(['bra', 'risque', 'niveau_de_risque']) }} as danger_raw,
        {{ rv('sat1') }} as avalanche_problem_1,
        {{ rv('sat2') }} as avalanche_problem_2,
        {{ rv('type_depart') }} as release_type,
        {{ rv('cause_depart') }} as trigger,
        {{ rv('taille_avalanche') }} as avalanche_size_raw,
        {{ rv('denivele') }} as vertical_drop_raw,
        {{ rv('longueur_coulee') }} as avalanche_length_raw,
        {{ rv('largeur_cassure') }} as crown_width_raw,
        {{ rv('hauteur_maxi_cassure') }} as crown_height_max_raw,
        {{ rv('sources_info') }} as info_source,
        to_json(r) as record,
        _source_file,
        _load_date
    from records
),

typed as (
    select
        file_family,
        accident_code,
        {{ excel_date('date_raw') }} as accident_date,
        date_raw,
        season_raw,
        lpad(regexp_extract(departement_raw, '^([0-9]+|2[AB])', 1), 2, '0') as departement,
        commune,
        massif,
        site,
        {{ dms_to_decimal('coordinates_raw', 'lat') }} as latitude,
        {{ dms_to_decimal('coordinates_raw', 'lon') }} as longitude,
        coordinates_raw,
        {{ to_num("regexp_extract(replace(altitude_raw, ' ', ''), '([0-9]+([.][0-9]+)?)', 1)") }} as altitude_m,
        inclination_class,
        aspect,
        {% for c in ['group', 'caught', 'fully_buried', 'partly_buried_critical', 'dead', 'injured', 'uninjured'] -%}
        try_cast(regexp_extract({{ c }}_raw, '^([0-9]+)', 1) as int) as {{ 'group_size' if c == 'group' else 'number_' ~ c }},
        {% endfor -%}
        activity,
        activity_non_recreational,
        equipment,
        movement,
        try_cast(regexp_extract(danger_raw, '([1-5])', 1) as int) as danger_level,
        avalanche_problem_1,
        avalanche_problem_2,
        release_type,
        trigger,
        try_cast(regexp_extract(avalanche_size_raw, '([1-5])', 1) as int) as avalanche_size_class,
        avalanche_size_raw,
        {% for c in ['vertical_drop', 'avalanche_length', 'crown_width', 'crown_height_max'] -%}
        {{ to_num("regexp_extract(" ~ c ~ "_raw, '([0-9]+([.][0-9]+)?)', 1)") }} as {{ c }}_m,
        {% endfor -%}
        info_source,
        record,
        file_name,
        _source_file,
        _load_date
    from extracted
)

select
    {{ surrogate_key(['file_family', 'coalesce(accident_code, sha2(record, 256))', 'accident_date']) }} as _key,
    *,
    current_timestamp() as _loaded_at
from typed
where accident_date is not null
qualify row_number() over (
    partition by file_family, coalesce(accident_code, sha2(record, 256)), accident_date
    order by _load_date desc, _source_file desc
) = 1
