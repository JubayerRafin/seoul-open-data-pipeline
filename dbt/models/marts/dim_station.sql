-- One row per line + station, with line metadata from the reference seed.
with stations as (
    select
        station_key,
        line_name,
        station_name,
        min(service_date) as first_seen,
        max(service_date) as last_seen
    from {{ ref('stg_card_subway_stats') }}
    group by all
),

latest as (
    select max(service_date) as last_day from {{ ref('stg_card_subway_stats') }}
)

select
    s.station_key,
    s.line_name,
    s.station_name,
    coalesce(l.line_name_en, s.line_name)   as line_name_en,
    coalesce(l.line_group, 'Unknown')       as line_group,
    coalesce(l.color_hex, '#888888')        as line_color,
    s.first_seen,
    s.last_seen,
    s.last_seen >= latest.last_day - interval 30 day as is_active
from stations s
cross join latest
left join {{ ref('subway_lines') }} l on l.line_name = s.line_name
