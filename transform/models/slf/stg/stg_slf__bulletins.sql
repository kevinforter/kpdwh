-- Lawinenbulletins (CAAML v5, JSON) aus bulletin-list: eine Zeile pro Bulletin und Sprache.
-- Eine Datei enthält eine Liste; jedes Element hat entweder «bulletins» (Collection) oder ist selbst ein Bulletin.
-- Das ganze Bulletin bleibt als JSON-Text (bulletin_json) erhalten, ods zerlegt Regionen, Gefahrenstufen, Probleme.

with files as (
    {{ landing_text(landing_path('raw_slf', 'bulletin_landing', 'bulletin_json', '*.json'), whole_text=true) }}
),

elements as (
    select
        _source_file,
        _load_date,
        explode(coalesce(from_json(value, 'array<string>'), array(value))) as element
    from files
),

bulletins as (
    select
        _source_file,
        _load_date,
        explode(
            coalesce(
                from_json(get_json_object(element, '$.bulletins'), 'array<string>'),
                case when get_json_object(element, '$.bulletinID') is not null then array(element) end
            )
        ) as bulletin_json
    from elements
),

typed as (
    select
        get_json_object(bulletin_json, '$.bulletinID') as bulletin_id,
        coalesce(get_json_object(bulletin_json, '$.lang'), regexp_extract(_source_file, 'bulletins_([a-z]{2})_', 1)) as lang,
        {{ to_ts("get_json_object(bulletin_json, '$.publicationTime')") }} as publication_ts,
        {{ to_ts("get_json_object(bulletin_json, '$.validTime.startTime')") }} as valid_start_ts,
        {{ to_ts("get_json_object(bulletin_json, '$.validTime.endTime')") }} as valid_end_ts,
        {{ to_ts("get_json_object(bulletin_json, '$.nextUpdate')") }} as next_update_ts,
        try_cast(get_json_object(bulletin_json, '$.unscheduled') as boolean) as is_unscheduled,
        bulletin_json,
        _source_file,
        _load_date
    from bulletins
)

select
    {{ surrogate_key(['bulletin_id', 'lang']) }} as _key,
    *,
    current_timestamp() as _loaded_at
from typed
where bulletin_id is not null
qualify row_number() over (partition by bulletin_id, lang order by _load_date desc, publication_ts desc, _source_file desc) = 1
