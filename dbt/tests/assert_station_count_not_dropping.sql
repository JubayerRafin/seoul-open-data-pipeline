-- A day with far fewer stations than usual is a partial upstream publish.
-- Fails when a day reports fewer than 90% of the median station count of the previous 14 days.
with counts as (
    select service_date, count(*) as stations
    from {{ ref('fct_station_daily') }}
    group by service_date
),

with_baseline as (
    select
        *,
        median(stations) over (order by service_date rows between 14 preceding and 1 preceding) as baseline
    from counts
)

select *
from with_baseline
where baseline is not null and stations < 0.9 * baseline
