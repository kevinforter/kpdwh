-- Lawinenereignisse von avalanche.report (Euregio Tirol–Südtirol–Trentino, Kärnten).
-- Pro Region und Saison ein JSON (Array von Meldungen) im Landing. Jede wöchentliche Ladung holt die letzten
-- drei Saisons neu, die ganze Reihe ab 1992 kommt nur aus einem einmaligen Backfill: darum ist stg die Historie.
-- Eine Meldung kann über mehrere Regionsabfragen kommen (gefiltert wird nach Warndienst); Schlüssel ist die
-- UUID der Meldung, die jüngste Ladung gewinnt (Meldungen werden oft Monate später verifiziert oder ergänzt).
-- Zahlen sind als Text deklariert und mit try_cast gewandelt, damit ein Typwechsel in alten LAWIS-Importen
-- nicht die ganze Meldung leert. incident_json enthält die ganze Meldung.

with files as (
    {{ landing_text(landing_path('raw_euregio', 'incidents_landing', 'incidents', 'incidents_*.json'), whole_text=true) }}
),

incidents as (
    select
        _source_file,
        _load_date,
        regexp_extract(_source_file, 'incidents_([A-Z]{2}(?:-[0-9A-Z]+)*)_([0-9]{4})[.]json$', 1) as query_region,
        try_cast(regexp_extract(_source_file, 'incidents_([A-Z]{2}(?:-[0-9A-Z]+)*)_([0-9]{4})[.]json$', 2) as int) as season_year,
        incident_json
    from files
    lateral view explode(from_json(value, 'array<string>')) as incident_json
),

parsed as (
    select
        *,
        from_json(
            incident_json,
            'id string, publishedAt string,
             publicData struct<
                 reportStatus: string, dateTime: string, timeAccuracy: string,
                 location: string, latitude: string, longitude: string, locationAccuracy: string, country: string,
                 avalancheRegion: string, publicAvalancheWarningService: string,
                 dangerRating: string,
                 avalancheProblems: array<struct<problemType: string, aspects: array<string>,
                                                 elevationLowerBound: string, elevationUpperBound: string>>,
                 relevantAvalancheProblem: string,
                 avalancheType: string, avalancheSize: string, avalancheLength: string,
                 startZoneAspect: string, startZoneAspectAccuracy: string,
                 startZoneElevation: string, startZoneElevationAccuracy: string,
                 startZoneIncline: string, startZoneMoisture: string,
                 trigger: string, slabWidth: string, crownDepthAvg: string,
                 personInvolvement: string,
                 involvementsFatalitiesBurials: struct<
                     numberInvolved: string, incidentActivity: array<string>, incidentTerrainType: array<string>,
                     fatalities: string, injuredSurvivors: string, uninjuredSurvivors: string,
                     caughtOnly: string, fullyBuried: string, partlyBuried: string
                 >,
                 incidentLede: map<string, string>,
                 attachments: array<string>
             >'
        ) as j
    from incidents
    where incident_json is not null
),

typed as (
    select
        j.id as incident_id,
        query_region,
        season_year,
        {{ to_ts('j.publishedAt') }} as published_at,
        j.publicData.reportStatus as report_status,
        {{ to_ts('j.publicData.dateTime') }} as incident_at,
        j.publicData.dateTime as incident_datetime_raw,
        j.publicData.timeAccuracy as time_accuracy,
        j.publicData.location as location,
        {{ to_num('j.publicData.latitude') }} as latitude,
        {{ to_num('j.publicData.longitude') }} as longitude,
        j.publicData.locationAccuracy as location_accuracy,
        j.publicData.country as country,
        j.publicData.avalancheRegion as avalanche_region,
        j.publicData.publicAvalancheWarningService as warning_service,
        j.publicData.dangerRating as danger_rating,
        j.publicData.avalancheProblems as avalanche_problems,
        j.publicData.relevantAvalancheProblem as relevant_avalanche_problem,
        j.publicData.avalancheType as avalanche_type,
        j.publicData.avalancheSize as avalanche_size,
        {{ to_num('j.publicData.avalancheLength') }} as avalanche_length,
        j.publicData.startZoneAspect as start_zone_aspect,
        j.publicData.startZoneAspectAccuracy as start_zone_aspect_accuracy,
        {{ to_num('j.publicData.startZoneElevation') }} as start_zone_elevation_m,
        j.publicData.startZoneElevationAccuracy as start_zone_elevation_accuracy,
        {{ to_num('j.publicData.startZoneIncline') }} as start_zone_incline_deg,
        j.publicData.startZoneMoisture as start_zone_moisture,
        j.publicData.trigger as trigger,
        {{ to_num('j.publicData.slabWidth') }} as slab_width,
        {{ to_num('j.publicData.crownDepthAvg') }} as crown_depth_avg,
        j.publicData.personInvolvement as person_involvement,
        try_cast(j.publicData.involvementsFatalitiesBurials.numberInvolved as int) as number_involved,
        try_cast(j.publicData.involvementsFatalitiesBurials.fatalities as int) as number_dead,
        try_cast(j.publicData.involvementsFatalitiesBurials.injuredSurvivors as int) as number_injured,
        try_cast(j.publicData.involvementsFatalitiesBurials.uninjuredSurvivors as int) as number_uninjured,
        try_cast(j.publicData.involvementsFatalitiesBurials.caughtOnly as int) as number_caught_only,
        try_cast(j.publicData.involvementsFatalitiesBurials.fullyBuried as int) as number_fully_buried,
        try_cast(j.publicData.involvementsFatalitiesBurials.partlyBuried as int) as number_partly_buried,
        j.publicData.involvementsFatalitiesBurials.incidentActivity as incident_activity,
        j.publicData.involvementsFatalitiesBurials.incidentTerrainType as incident_terrain_type,
        coalesce(j.publicData.incidentLede['de'], j.publicData.incidentLede['en'], j.publicData.incidentLede['it'])
            as incident_lede_html,
        coalesce(size(j.publicData.attachments), 0) as attachment_count,
        incident_json,
        _source_file,
        _load_date
    from parsed
)

select
    incident_id as _key,
    *,
    current_timestamp() as _loaded_at
from typed
where incident_id is not null
qualify row_number() over (partition by incident_id order by _load_date desc, _source_file desc) = 1
