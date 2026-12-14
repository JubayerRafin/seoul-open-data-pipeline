-- Station-days that are far from normal for that station on that kind of day.
-- Baseline: median traffic of the same station, same day type, over the previous
-- N days (var anomaly_baseline_days). The median ignores one-off spikes in the
-- baseline itself. Days with too little history or tiny baselines are skipped.
with scored as (
    select
        service_date,
        station_key,
        line_name,
        station_name,
        day_type,
        total_traffic,
        median(total_traffic) over (
            partition by station_key, day_type
            order by service_date
            range between interval {{ var('anomaly_baseline_days') }} day preceding and interval 1 day preceding
        ) as baseline_traffic,
        count(*) over (
            partition by station_key, day_type
            order by service_date
            range between interval {{ var('anomaly_baseline_days') }} day preceding and interval 1 day preceding
        ) as baseline_days
    from {{ ref('fct_station_daily') }}
)

select
    *,
    round(total_traffic / baseline_traffic, 2) as ratio_to_baseline,
    case when total_traffic > baseline_traffic then 'spike' else 'drop' end as direction
from scored
where baseline_days >= 4
  and baseline_traffic >= 500
  and (
      total_traffic >= baseline_traffic * {{ var('anomaly_ratio') }}
      or total_traffic <= baseline_traffic / {{ var('anomaly_ratio') }}
  )
