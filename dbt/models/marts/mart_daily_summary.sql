-- City-wide totals per day, with week-over-week change and a 7-day average.
with daily as (
    select
        service_date,
        any_value(day_type)         as day_type,
        count(*)                    as stations_reporting,
        sum(boardings)              as boardings,
        sum(alightings)             as alightings
    from {{ ref('fct_station_daily') }}
    group by service_date
)

select
    d.*,
    lag(d.boardings, 7) over w                                                  as boardings_same_day_last_week,
    round(100.0 * (d.boardings / nullif(lag(d.boardings, 7) over w, 0) - 1), 1) as wow_change_pct,
    round(avg(d.boardings) over (order by d.service_date rows between 6 preceding and current row)) as boardings_7d_avg
from daily d
window w as (order by d.service_date)
