-- Parameter-Katalog (Kürzel wie tre200d0, Beschreibung, Einheit, Granularität), jüngster Stand.

with records as (
    select 'smn' as network, *
    from ({{ csv_records_native(latest_partition('raw_meteoschweiz', 'smn_meta_landing', 'smn_meta') ~ '/*_meta_parameters.csv', sep=';', encoding='ISO-8859-1') }})
    union all
    select 'smn_precip' as network, *
    from ({{ csv_records_native(latest_partition('raw_meteoschweiz', 'smn_precip_meta_landing', 'smn_precip_meta') ~ '/*_meta_parameters.csv', sep=';', encoding='ISO-8859-1') }})
),

typed as (
    select
        network,
        lower({{ rv('parameter_shortname') }}) as parameter,
        {{ rv('parameter_description_de') }} as description_de,
        {{ rv('parameter_description_en') }} as description_en,
        {{ rv('parameter_group_de') }} as group_de,
        {{ rv('parameter_group_en') }} as group_en,
        upper({{ rv('parameter_granularity') }}) as granularity,
        try_cast({{ rv('parameter_decimals') }} as int) as decimals,
        {{ rv('parameter_datatype') }} as datatype,
        {{ rv('parameter_unit') }} as unit,
        _source_file,
        _load_date
    from records
)

select
    {{ surrogate_key(['network', 'parameter']) }} as _key,
    *,
    current_timestamp() as _loaded_at
from typed
where parameter is not null
qualify row_number() over (partition by network, parameter order by _load_date desc, _source_file desc) = 1
