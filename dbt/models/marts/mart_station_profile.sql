-- One row per station: its typical day by day type over the last 90 days of data.
-- Answers: which stations are busiest, and which are commuter stations (busy on weekdays,
-- quiet at weekends) versus leisure stations (the other way round).
with recent as (
    select f.*
    from {{ ref('fct_station_daily') }} f
    where f.service_date > (select max(service_date) from {{ ref('fct_station_daily') }}) - interval 90 day
),

by_type as (
    select
        station_key,
        avg(total_traffic) filter (where day_type = 'weekday') as avg_weekday_traffic,
        avg(total_traffic) filter (where day_type = 'weekend') as avg_weekend_traffic,
        avg(total_traffic) filter (where day_type = 'holiday') as avg_holiday_traffic,
        avg(net_inflow) filter (where day_type = 'weekday')   as avg_weekday_net_inflow,
        count(*)                                              as days_observed
    from recent
    group by station_key
)

select
    s.station_key,
    s.line_name,
    s.line_name_en,
    s.station_name,
    round(b.avg_weekday_traffic)                                          as avg_weekday_traffic,
    round(b.avg_weekend_traffic)                                          as avg_weekend_traffic,
    round(b.avg_holiday_traffic)                                          as avg_holiday_traffic,
    round(b.avg_weekday_net_inflow)                                       as avg_weekday_net_inflow,
    round(b.avg_weekend_traffic / nullif(b.avg_weekday_traffic, 0), 3)    as weekend_to_weekday_ratio,
    rank() over (order by b.avg_weekday_traffic desc nulls last)         as weekday_rank,
    b.days_observed
from by_type b
join {{ ref('dim_station') }} s using (station_key)
