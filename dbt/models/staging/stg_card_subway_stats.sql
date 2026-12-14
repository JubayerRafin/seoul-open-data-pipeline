-- Staging: one clean, typed row per station and day, with English column names.
-- Nothing is aggregated here; this layer only renames, casts and removes duplicates.
with source as (
    select * from {{ source('raw', 'card_subway_stats') }}
),

typed as (
    select
        strptime(use_ymd, '%Y%m%d')::date                                    as service_date,
        trim(sbwy_rout_ln_nm)                                                as line_name,
        trim(sbwy_stns_nm)                                                   as station_name,
        round(replace(gton_tnope, ',', '')::double)::bigint                  as boardings,
        round(replace(gtoff_tnope, ',', '')::double)::bigint                 as alightings,
        reg_ymdt                                                             as registered_raw,
        _source                                                              as source,
        _load_id                                                             as load_id,
        _loaded_at                                                           as loaded_at
    from source
)

select
    md5(line_name || '|' || station_name) as station_key,
    *
from typed
-- the loader already replaces whole days, this is a second guard against duplicates
qualify row_number() over (partition by service_date, line_name, station_name order by loaded_at desc) = 1
