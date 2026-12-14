-- The fact table: one row per station and day.
-- Incremental: each run only reprocesses days whose raw rows were loaded after the
-- previous build (a re-loaded old day is picked up too), then replaces those days.
{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key=['service_date', 'station_key'],
        on_schema_change='append_new_columns'
    )
}}

with staged as (
    select * from {{ ref('stg_card_subway_stats') }}
    {% if is_incremental() %}
    where service_date in (
        select distinct service_date
        from {{ ref('stg_card_subway_stats') }}
        where loaded_at > (select coalesce(max(loaded_at), '1900-01-01'::timestamp) from {{ this }})
    )
    {% endif %}
)

select
    s.service_date,
    s.station_key,
    s.line_name,
    s.station_name,
    d.day_type,
    s.boardings,
    s.alightings,
    s.boardings + s.alightings  as total_traffic,
    s.alightings - s.boardings  as net_inflow,      -- > 0: more people arrive than leave (offices, hubs)
    s.source,
    s.loaded_at
from staged s
join {{ ref('dim_date') }} d on d.date_day = s.service_date
