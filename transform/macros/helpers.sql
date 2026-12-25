{#- Zeitstempel aus ISO-Text (mit/ohne T, Z, Offset) oder einem expliziten Format. -#}
{% macro to_ts(expr, fmt=none) -%}
    {%- if fmt -%}try_to_timestamp({{ expr }}, '{{ fmt }}'){%- else -%}try_cast({{ expr }} as timestamp){%- endif -%}
{%- endmacro %}


{% macro to_num(expr) -%}
    try_cast({{ expr }} as double)
{%- endmacro %}


{% macro surrogate_key(cols) -%}
    sha2(concat_ws('|', {% for c in cols %}coalesce(cast({{ c }} as string), '∅'){% if not loop.last %}, {% endif %}{% endfor %}), 256)
{%- endmacro %}


{#- CAAML-Gefahrenstufe -> Zahl 1–5 (no_snow / no_rating -> NULL). -#}
{% macro danger_level(expr) -%}
    case lower({{ expr }})
        when 'low' then 1
        when 'moderate' then 2
        when 'considerable' then 3
        when 'high' then 4
        when 'very_high' then 5
    end
{%- endmacro %}


{#- Kalender-Dimension. Hydrologisches Jahr 1.10.–30.9. (benannt nach dem Endjahr), Lawinenwinter Nov–Mai. -#}
{% macro dim_date(start_date) -%}
    select
        d as date_day,
        year(d) as year,
        quarter(d) as quarter,
        month(d) as month,
        day(d) as day_of_month,
        weekday(d) + 1 as iso_day_of_week,
        weekofyear(d) as iso_week,
        date_format(d, 'EEEE') as day_name_en,
        weekday(d) >= 5 as is_weekend,
        case when month(d) >= 10 then year(d) + 1 else year(d) end as hydrological_year,
        case
            when month(d) in (11, 12) then concat(year(d), '/', right(cast(year(d) + 1 as string), 2))
            when month(d) between 1 and 5 then concat(year(d) - 1, '/', right(cast(year(d) as string), 2))
        end as avalanche_winter,
        case
            when month(d) in (12, 1, 2) then 'winter'
            when month(d) in (3, 4, 5) then 'spring'
            when month(d) in (6, 7, 8) then 'summer'
            else 'autumn'
        end as meteo_season
    from (select explode(sequence(date'{{ start_date }}', date_add(current_date(), 366), interval 1 day)) as d)
{%- endmacro %}


{#- Gemeindename -> Join-Schlüssel: klein, ohne Akzente und Satzzeichen, St/Ste ausgeschrieben
    («St Etienne» = «Saint-Étienne»). -#}
{% macro commune_key(expr) -%}
    {%- set plain = "translate(replace(lower(" ~ expr ~ "), 'œ', 'oe'), 'àâäçéèêëîïôöùûüÿ', 'aaaceeeeiioouuuy')" -%}
    {%- set words = "trim(regexp_replace(" ~ plain ~ ", '[^a-z0-9]+', ' '))" -%}
    regexp_replace(regexp_replace({{ words }}, '(^| )st(?= |$)', '$1saint'), '(^| )ste(?= |$)', '$1sainte')
{%- endmacro %}
