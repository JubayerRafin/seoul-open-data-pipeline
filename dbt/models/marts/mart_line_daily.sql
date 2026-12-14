-- Totals per line and day.
select
    f.service_date,
    f.day_type,
    s.line_name,
    s.line_name_en,
    s.line_group,
    s.line_color,
    count(*)            as stations,
    sum(f.boardings)    as boardings,
    sum(f.alightings)   as alightings
from {{ ref('fct_station_daily') }} f
join {{ ref('dim_station') }} s using (station_key)
group by all
